package nightwatch

import (
	"context"
	"log/slog"
	"regexp"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel/trace"

	laravel "go.laravel.com"
	"go.laravel.com/event"
	"go.laravel.com/log"
	"go.laravel.com/web"

	"github.com/reusserdesign/laravel-go-nightwatch/internal/address"
	"github.com/reusserdesign/laravel-go-nightwatch/internal/hashing"
)

// Hidden context keys, which carry Nightwatch's trace, sampling decision,
// and user into the queued jobs a request dispatches, as laravel/nightwatch
// keeps them in Laravel's hidden context.
const (
	hiddenTrace    = "nightwatch_trace_id"
	hiddenSampling = "nightwatch_should_sample"
	hiddenUser     = "nightwatch_user_id"
)

// Core is the running Nightwatch service: the application's sampling
// decisions, hooks, and the executions whose records it buffers. Reach it
// with [From].
type Core struct {
	config    Config
	deploy    string
	server    string
	tokenHash string
	root      string
	transport *transport

	// user returns the details of the authenticated user that ctx
	// carries, and users finds a user's details by ID.
	user  func(ctx context.Context) (string, *UserDetails)
	users func(ctx context.Context, id string) *UserDetails

	rejectKeys []keyMatcher

	mu       sync.Mutex
	requests map[string]*execution
	commands map[string]*execution
	tasks    map[string]*execution
	jobs     map[string]*execution
	// taskFinished remembers the tasks that sent a record, so the
	// TaskFailed that follows TaskFinished doesn't send another.
	finishedTasks map[string]bool
}

func newCore(cfg Config, root string) *Core {
	c := &Core{
		config:        cfg,
		deploy:        restrict(cfg.Deployment, tinyText),
		server:        restrict(cfg.Server, tinyText),
		tokenHash:     hashing.TokenHash(cfg.Token),
		root:          strings.TrimRight(root, "/"),
		requests:      map[string]*execution{},
		commands:      map[string]*execution{},
		tasks:         map[string]*execution{},
		jobs:          map[string]*execution{},
		finishedTasks: map[string]bool{},
	}
	network, addr, err := address.Parse(cfg.Ingest.URI, c.root)
	if err != nil {
		network, addr = "tcp", cfg.Ingest.URI
	}
	c.transport = &transport{
		network:           network,
		address:           addr,
		connectionTimeout: cfg.Ingest.ConnectionTimeout,
		timeout:           cfg.Ingest.Timeout,
		tokenHash:         c.tokenHash,
	}
	keys := cfg.Hooks.RejectCacheKeys
	if !cfg.Hooks.CaptureDefaultVendorCacheKeys {
		keys = append(DefaultVendorCacheKeys(), keys...)
	}
	for _, key := range keys {
		pattern, err := regexp.Compile(key)
		if err != nil {
			pattern = nil
		}
		c.rejectKeys = append(c.rejectKeys, keyMatcher{text: key, pattern: pattern})
	}
	c.user = func(context.Context) (string, *UserDetails) { return "", nil }
	c.users = func(context.Context, string) *UserDetails { return nil }

	return c
}

// Config returns the settings.
func (c *Core) Config() Config {
	return c.config
}

// Enabled reports whether Nightwatch records anything.
func (c *Core) Enabled() bool {
	return c.config.Enabled
}

// Ping checks that the agent is running and accepting connections, as
// nightwatch:status does.
func (c *Core) Ping() error {
	return c.transport.ping()
}

// keyMatcher matches cache keys, as a regular expression or else exactly.
type keyMatcher struct {
	text    string
	pattern *regexp.Regexp
}

func (m keyMatcher) matches(key string) bool {
	if m.pattern == nil {
		return key == m.text
	}
	// laravel/nightwatch keeps Laravel's flexible cache markers.
	if m.text == `^illuminate:` && strings.HasPrefix(key, "illuminate:cache:flexible:created:") {
		return false
	}

	return m.pattern.MatchString(key)
}

type executionKey struct{}

// tags are the work a context belongs to, as the application's log lines
// name it.
type tags struct {
	requestID string
	command   string
	task      string
	job       string
	jobID     string
}

// collector is a handler that keeps the attributes it receives.
type collector struct{ attrs *[]slog.Attr }

func (collector) Enabled(context.Context, slog.Level) bool { return true }
func (c collector) Handle(_ context.Context, r slog.Record) error {
	r.Attrs(func(a slog.Attr) bool {
		*c.attrs = append(*c.attrs, a)

		return true
	})

	return nil
}
func (c collector) WithAttrs([]slog.Attr) slog.Handler { return c }
func (c collector) WithGroup(string) slog.Handler      { return c }

// noSpan replaces ctx's span with one that records nothing, so reading
// ctx's tags adds no span event.
var noSpan = trace.SpanFromContext(context.Background())

// tagsOf reads which request, command, task, or job ctx belongs to from
// the attributes Laravel adds to each log line.
func tagsOf(ctx context.Context) tags {
	var attrs []slog.Attr
	handler := web.LogHandler(collector{attrs: &attrs})
	_ = handler.Handle(trace.ContextWithSpan(ctx, noSpan), slog.NewRecord(time.Time{}, 0, "", 0))
	// The values added with log.With come last.
	attrs = attrs[:max(len(attrs)-len(log.Attrs(ctx)), 0)]

	var t tags
	for _, a := range attrs {
		switch a.Key {
		case "request_id":
			t.requestID = a.Value.String()
		case "command":
			t.command = a.Value.String()
		case "task":
			t.task = a.Value.String()
		case "job":
			t.job = a.Value.String()
		case "job_id":
			t.jobID = a.Value.String()
		}
	}

	return t
}

// executionOf returns the execution ctx belongs to: its request's, then its
// command's, its scheduled task's, or its job attempt's. It returns nil for
// work outside any, such as a long-running command between jobs.
func (c *Core) executionOf(ctx context.Context) *execution {
	if ctx == nil {
		return nil
	}
	if e, ok := ctx.Value(executionKey{}).(*execution); ok {
		return e
	}
	t := tagsOf(ctx)

	c.mu.Lock()
	defer c.mu.Unlock()
	if t.requestID != "" {
		if e, ok := c.requests[t.requestID]; ok {
			return e
		}
	}
	switch {
	case t.command != "":
		e, ok := c.commands[t.command]
		if !ok {
			e = c.startCommandLocked(ctx, t.command, time.Now())
		}

		return e
	case t.task != "":
		e, ok := c.tasks[t.task]
		if !ok {
			e = c.startTaskLocked(ctx, t.task)
		}

		return e
	case t.jobID != "":
		e, ok := c.jobs[t.jobID]
		if !ok {
			e = c.startJobLocked(ctx, t.jobID, t.job)
		}

		return e
	}

	return nil
}

// startCommandLocked begins the execution of a command, sampled at
// NIGHTWATCH_COMMAND_SAMPLE_RATE unless the context decided already.
func (c *Core) startCommandLocked(ctx context.Context, name string, started time.Time) *execution {
	trace, _ := log.Hidden[string](ctx, hiddenTrace)
	e := c.newExecution(ctx, sourceCommand, started, trace)
	e.name, e.preview = name, restrict(name, tinyText)
	e.stage = stageAction
	switch sampled, decided := log.Hidden[bool](ctx, hiddenSampling); {
	case !c.config.Hooks.CaptureDefaultVendorCommands && contains(DefaultVendorCommands(), name):
		e.sample(0)
	case decided:
		e.sample(rateOf(sampled))
	default:
		e.sample(c.config.Sampling.Commands)
	}
	c.commands[name] = e

	return e
}

// startTaskLocked begins the execution of a scheduled task, with a trace of
// its own.
func (c *Core) startTaskLocked(ctx context.Context, name string) *execution {
	e := c.newExecution(ctx, sourceSchedule, time.Now(), "")
	e.name, e.preview = name, restrict(name, tinyText)
	e.stage = stageAction
	if !c.config.Hooks.CaptureDefaultVendorCommands {
		command, _, _ := strings.Cut(strings.TrimSpace(name), " ")
		if contains(DefaultVendorCommands(), command) {
			e.sample(0)
			c.tasks[name] = e
			delete(c.finishedTasks, name)

			return e
		}
	}
	e.sample(c.config.Sampling.ScheduledTasks)
	c.tasks[name] = e
	delete(c.finishedTasks, name)

	return e
}

// startJobLocked begins the execution of a job attempt. It continues the
// trace of the work that dispatched the job, and is sampled when that work
// was, or when nothing decided.
func (c *Core) startJobLocked(ctx context.Context, id, name string) *execution {
	trace, _ := log.Hidden[string](ctx, hiddenTrace)
	e := c.newExecution(ctx, sourceJob, time.Now(), trace)
	e.id = hashing.UUID()
	e.preview = restrict(name, tinyText)
	e.stage = stageAction
	if user, ok := log.Hidden[string](ctx, hiddenUser); ok {
		e.userID = restrict(user, tinyText)
	}
	sampled, decided := log.Hidden[bool](ctx, hiddenSampling)
	e.sample(rateOf(sampled || !decided))
	c.jobs[id] = e
	c.forgetStaleJobsLocked()

	return e
}

// forgetStaleJobsLocked drops job attempts that never finished, such as
// jobs that ran without a worker, an hour after they started.
func (c *Core) forgetStaleJobsLocked() {
	for id, e := range c.jobs {
		if time.Since(e.started) > time.Hour {
			delete(c.jobs, id)
		}
	}
}

func rateOf(sampled bool) float64 {
	if sampled {
		return 1
	}

	return 0
}

func contains(list []string, value string) bool {
	for _, item := range list {
		if item == value {
			return true
		}
	}

	return false
}

// ingesting dispatches [IngestingEvents] and reports whether every
// listener let the records through.
func (c *Core) ingesting(ctx context.Context, records []any) bool {
	return event.Dispatch(ctx, IngestingEvents{Records: records}) == nil
}

// unrecoverable hands an error Nightwatch can't recover from to
// Config.HandleUnrecoverableErrors.
func (c *Core) unrecoverable(_ context.Context, err error) {
	if handle := c.config.HandleUnrecoverableErrors; handle != nil {
		func() {
			defer func() { _ = recover() }()
			handle(err)
		}()
	}
}

// ignoring runs a hook with the execution paused.
func (c *Core) ignoring(e *execution, hook func()) {
	if e == nil {
		hook()

		return
	}
	e.mu.Lock()
	paused := e.paused
	e.paused = true
	e.mu.Unlock()
	defer func() {
		e.mu.Lock()
		e.paused = paused
		e.mu.Unlock()
	}()
	hook()
}

// IngestingEvents is dispatched before records are sent to the agent. A
// listener that returns an error drops them, as a listener that returns
// false does in laravel/nightwatch.
type IngestingEvents struct {
	// Records are the records about to be sent.
	Records []any
}

// EventCount returns how many records are events: every record except
// user records.
func (e IngestingEvents) EventCount() int {
	count := 0
	for _, r := range e.Records {
		if _, ok := r.(userRecord); !ok {
			count++
		}
	}

	return count
}

var (
	inList     = regexp.MustCompile(`in \([\d?\s,]+\)`)
	valuesList = regexp.MustCompile(`values [(?,\s)]+`)
)

// lookup returns the Core that ctx's application installed, or nil.
func lookup(ctx context.Context) (c *Core) {
	if ctx == nil {
		return nil
	}
	if e, ok := ctx.Value(executionKey{}).(*execution); ok {
		return e.core
	}
	defer func() {
		if recover() != nil {
			c = nil
		}
	}()

	return laravel.ServicesOf[*Core](ctx)
}
