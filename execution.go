package nightwatch

import (
	"context"
	"math/rand/v2"
	"runtime/metrics"
	"sync"
	"time"

	"github.com/reusserdesign/laravel-go-nightwatch/internal/hashing"
)

// Execution stages, as laravel/nightwatch's ExecutionStage names them.
const (
	stageBootstrap        = "bootstrap"
	stageBeforeMiddleware = "before_middleware"
	stageAction           = "action"
	stageRender           = "render"
	stageAfterMiddleware  = "after_middleware"
	stageSending          = "sending"
	stageTerminating      = "terminating"
	stageEnd              = "end"
)

// Execution sources.
const (
	sourceRequest  = "request"
	sourceCommand  = "command"
	sourceJob      = "job"
	sourceSchedule = "schedule"
)

// resolver builds a record when the buffer is sent, so fields that are
// only known at the end, such as the user, are filled in.
type resolver func() any

// execution is the state of one request, command, job attempt, or
// scheduled task, as laravel/nightwatch's RequestState and CommandState
// are, with its own buffer of records. Go serves many at once, so each has
// its own.
type execution struct {
	core *Core

	mu        sync.Mutex
	source    string
	ctx       context.Context
	started   time.Time
	trace     string
	id        string
	stage     string
	stageAt   time.Time
	durations map[string]time.Duration
	count     counters
	preview   string
	userID    string
	user      *UserDetails
	// userTried reports whether the user's details were looked up.
	userTried bool
	sampling  bool
	paused    bool
	buffer    []resolver
	ingesting bool
	// failures are the framework's error lines, which the report hook
	// that follows each reads its location from.
	failures []failureLine
	// name is the command's or task's name.
	name string
	// finished reports whether the execution's records were sent.
	finished bool
}

func (c *Core) newExecution(ctx context.Context, source string, started time.Time, trace string) *execution {
	if trace == "" {
		trace = hashing.UUID()
	}
	e := &execution{
		core:      c,
		source:    source,
		ctx:       context.WithoutCancel(ctx),
		started:   started,
		trace:     trace,
		id:        trace,
		stage:     stageBootstrap,
		stageAt:   started,
		durations: map[string]time.Duration{},
		sampling:  true,
	}

	return e
}

// sample decides, with probability rate, whether the execution's records
// are sent, as Nightwatch::sample does. A rate outside 0 to 1 is 0.
func (e *execution) sample(rate float64) bool {
	if rate < 0 || rate > 1 {
		rate = 0
	}
	sampled := rand.Float64() < rate || rate == 1
	e.mu.Lock()
	e.sampling = sampled
	e.mu.Unlock()

	return sampled
}

func (e *execution) isSampling() bool {
	e.mu.Lock()
	defer e.mu.Unlock()

	return e.sampling
}

// enter moves the execution to stage, recording how long the last one took.
func (e *execution) enter(stage string, at time.Time) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.stage == stage {
		return
	}
	e.durations[e.stage] = at.Sub(e.stageAt)
	e.stage, e.stageAt = stage, at
}

func (e *execution) currentStage() string {
	e.mu.Lock()
	defer e.mu.Unlock()

	return e.stage
}

// fields returns the fields a record of work in the execution carries.
// The user and preview are read when the record is sent.
func (e *execution) fields(group, stage string) executionFields {
	e.mu.Lock()
	defer e.mu.Unlock()

	return executionFields{
		Deploy:           e.core.deploy,
		Server:           e.core.server,
		Group:            group,
		TraceID:          e.trace,
		ExecutionSource:  e.source,
		ExecutionID:      e.id,
		ExecutionPreview: e.preview,
		ExecutionStage:   stage,
		User:             e.userID,
	}
}

// write buffers a record, sending the buffer once it holds EventBuffer
// records while the execution is sampled, or dropping the oldest record
// otherwise, as RecordsBuffer does.
func (e *execution) write(record resolver) {
	e.mu.Lock()
	if e.ingesting || e.finished {
		e.mu.Unlock()

		return
	}
	limit := max(e.core.config.Ingest.EventBuffer, 1)
	if len(e.buffer) >= limit {
		e.buffer = e.buffer[1:]
	}
	e.buffer = append(e.buffer, record)
	full := len(e.buffer) >= limit && e.sampling
	e.mu.Unlock()

	if full {
		e.digest()
	}
}

// writeNow sends a record at once, as an unhandled exception is.
func (e *execution) writeNow(record resolver) {
	e.mu.Lock()
	if e.ingesting {
		e.mu.Unlock()

		return
	}
	e.mu.Unlock()
	e.send([]resolver{record})
}

// digest sends the buffered records.
func (e *execution) digest() {
	e.mu.Lock()
	records := e.buffer
	e.buffer = nil
	e.mu.Unlock()
	if len(records) > 0 {
		e.send(records)
	}
}

// send resolves records, lets the IngestingEvents listeners see them, and
// sends them to the agent.
func (e *execution) send(records []resolver) {
	resolved := make([]any, 0, len(records))
	for _, r := range records {
		if record := r(); record != nil {
			resolved = append(resolved, record)
		}
	}
	if len(resolved) == 0 {
		return
	}

	e.mu.Lock()
	e.ingesting = true
	e.mu.Unlock()
	allowed := e.core.ingesting(e.ctx, resolved)
	e.mu.Lock()
	e.ingesting = false
	e.mu.Unlock()
	if !allowed {
		return
	}

	if err := e.core.transport.send(resolved); err != nil {
		e.core.unrecoverable(e.ctx, err)
	}
}

// finish sends the buffered records when the execution is sampled, and
// drops them otherwise, as Core::finishExecution does.
func (e *execution) finish() {
	e.mu.Lock()
	if e.finished {
		e.mu.Unlock()

		return
	}
	sampling := e.sampling
	e.mu.Unlock()
	if sampling {
		e.digest()
	}
	e.mu.Lock()
	e.finished = true
	e.buffer = nil
	e.mu.Unlock()
}

// snapshot returns the execution's counts, for its own record.
func (e *execution) snapshot() counters {
	e.mu.Lock()
	defer e.mu.Unlock()
	c := e.count
	c.PeakMemoryUsage = memoryInUse()
	c.ExceptionPreview = restrict(c.ExceptionPreview, tinyText)

	return c
}

// memorySample reads the memory the Go runtime holds from the operating
// system. Go has no per-request peak, so records carry the process's.
var memorySample = []metrics.Sample{{Name: "/memory/classes/total:bytes"}}
var memoryMu sync.Mutex

func memoryInUse() uint64 {
	memoryMu.Lock()
	defer memoryMu.Unlock()
	metrics.Read(memorySample)
	if memorySample[0].Value.Kind() != metrics.KindUint64 {
		return 0
	}

	return memorySample[0].Value.Uint64()
}
