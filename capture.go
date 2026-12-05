package nightwatch

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.laravel.com/log"

	"github.com/reusserdesign/laravel-go-nightwatch/internal/hashing"
)

// handler sees every record the application logs before passing it on. It
// turns Laravel's own lines for queries, cache operations, outgoing
// requests, mail, and finished commands into Nightwatch records, and every
// other line at or above Filtering.LogLevel into a log record.
//
// Laravel writes its own lines at the debug level, so the handler reports
// itself enabled for debug records; it passes a record on only when the
// application's own handler is enabled for it.
type handler struct {
	next   slog.Handler
	core   *Core
	attrs  []slog.Attr
	groups []string
}

func (h *handler) Enabled(ctx context.Context, level slog.Level) bool {
	return level >= slog.LevelDebug || h.next.Enabled(ctx, level)
}

func (h *handler) Handle(ctx context.Context, r slog.Record) error {
	h.capture(ctx, r)
	if !h.next.Enabled(ctx, r.Level) {
		return nil
	}

	return h.next.Handle(ctx, r)
}

func (h *handler) WithAttrs(attrs []slog.Attr) slog.Handler {
	if len(attrs) == 0 {
		return h
	}
	clone := *h
	clone.next = h.next.WithAttrs(attrs)
	clone.attrs = append(slices.Clip(h.attrs), nest(h.groups, attrs)...)

	return &clone
}

func (h *handler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	clone := *h
	clone.next = h.next.WithGroup(name)
	clone.groups = append(slices.Clip(h.groups), name)

	return &clone
}

// nest puts attrs inside the groups.
func nest(groups []string, attrs []slog.Attr) []slog.Attr {
	for _, group := range slices.Backward(groups) {
		attrs = []slog.Attr{slog.Attr{Key: group, Value: slog.GroupValue(attrs...)}}
	}

	return attrs
}

type ignoredKey struct{}

// capture records r, if it belongs to an execution.
func (h *handler) capture(ctx context.Context, r slog.Record) {
	c := h.core
	if ctx == nil || ctx.Value(ignoredKey{}) != nil {
		return
	}
	e := c.executionOf(ctx)
	if e == nil {
		return
	}
	e.mu.Lock()
	paused, finished := e.paused, e.finished
	e.mu.Unlock()
	if paused || finished {
		return
	}
	c.rememberUser(ctx, e)

	attrs := recordAttrs(r)
	if pkg, ok := frameworkPackage(r.PC); ok {
		switch {
		case pkg == "db" && r.Message == "query":
			c.query(ctx, e, r, attrs)

			return
		case pkg == "cache" && strings.HasPrefix(r.Message, "cache "):
			c.cacheEvent(e, r, attrs)

			return
		case pkg == "mail" && r.Message == "mail sent":
			c.mail(e, r, attrs)

			return
		case pkg == "httpclient" && has(attrs, "duration_ms"):
			c.outgoingRequest(e, r, attrs)

			return
		case pkg == "" && r.Message == "command finished":
			c.commandFinished(e, r, attrs)

			return
		case (pkg == "web" && has(attrs, "status") && has(attrs, "duration_ms")) ||
			(pkg == "process" && r.Message == "process finished") ||
			r.Message == "SMS sent" || r.Message == "Slack message posted":
			return
		}
		if r.Level >= slog.LevelError && has(attrs, "type") {
			e.addFailure(r, attrs)
		}
	}
	if r.Level >= c.config.Filtering.LogLevel {
		c.log(ctx, e, r, h.attrs, attrs)
	}
}

// recordAttrs returns r's attributes by key.
func recordAttrs(r slog.Record) map[string]slog.Value {
	attrs := make(map[string]slog.Value, r.NumAttrs())
	r.Attrs(func(a slog.Attr) bool {
		attrs[a.Key] = a.Value.Resolve()

		return true
	})

	return attrs
}

func has(attrs map[string]slog.Value, key string) bool {
	_, ok := attrs[key]

	return ok
}

// float reads a number attribute.
func float(attrs map[string]slog.Value, key string) float64 {
	v, ok := attrs[key]
	if !ok {
		return 0
	}
	switch v.Kind() {
	case slog.KindFloat64:
		return v.Float64()
	case slog.KindInt64:
		return float64(v.Int64())
	case slog.KindUint64:
		return float64(v.Uint64())
	case slog.KindDuration:
		return float64(v.Duration().Milliseconds())
	default:
		f, _ := strconv.ParseFloat(v.String(), 64)

		return f
	}
}

func milliseconds(ms float64) time.Duration {
	return time.Duration(ms * float64(time.Millisecond))
}

var framework sync.Map

// frameworkPackage reports whether pc is in Laravel itself, and which of
// its packages: "" for go.laravel.com, "db" for go.laravel.com/db.
func frameworkPackage(pc uintptr) (string, bool) {
	if pc == 0 {
		return "", false
	}
	type found struct {
		pkg string
		ok  bool
	}
	if f, ok := framework.Load(pc); ok {
		return f.(found).pkg, f.(found).ok
	}
	frame, _ := runtime.CallersFrames([]uintptr{pc}).Next()
	var f found
	switch name := frame.Function; {
	case strings.HasPrefix(name, "go.laravel.com."), strings.HasPrefix(name, rootPackage+"."):
		f = found{ok: true}
	case strings.HasPrefix(name, "go.laravel.com/"):
		rest := strings.TrimPrefix(name, "go.laravel.com/")
		if i := strings.IndexAny(rest, "./"); i >= 0 {
			rest = rest[:i]
		}
		f = found{pkg: rest, ok: true}
	}
	framework.Store(pc, f)

	return f.pkg, f.ok
}

// skipped are the callers that aren't the application's code that ran a
// query.
var skipped = []string{
	"runtime.", "log/slog.", "go.laravel.com/", "go.laravel.com.", rootPackage + ".", "database/sql.", "context.",
	"sync.", "reflect.", "internal/", "iter.", "slices.", "maps.",
	"github.com/reusserdesign/laravel-go-nightwatch.", "github.com/reusserdesign/laravel-go-nightwatch/",
}

// callerLocation returns the file and line of the application's code that
// called into Laravel, relative to the application's root.
func (c *Core) callerLocation() (string, int) {
	pcs := make([]uintptr, 64)
	n := runtime.Callers(3, pcs)
	frames := runtime.CallersFrames(pcs[:n])
	for {
		frame, more := frames.Next()
		if frame.Function != "" && !slices.ContainsFunc(skipped, func(prefix string) bool {
			return strings.HasPrefix(frame.Function, prefix)
		}) {
			return c.normalizeFile(frame.File), frame.Line
		}
		if !more {
			return "", 0
		}
	}
}

// normalizeFile returns file relative to the application's root.
func (c *Core) normalizeFile(file string) string {
	if c.root != "" && strings.HasPrefix(file, c.root+"/") {
		return strings.TrimPrefix(file, c.root+"/")
	}

	return file
}

// query records a query from Laravel's query line.
func (c *Core) query(ctx context.Context, e *execution, r slog.Record, attrs map[string]slog.Value) {
	if c.config.Filtering.IgnoreQueries {
		return
	}
	duration := milliseconds(float(attrs, "duration_ms"))
	file, line := c.callerLocation()
	q := &Query{
		SQL:        attrs["sql"].String(),
		File:       file,
		Line:       line,
		Duration:   duration,
		Connection: attrs["dialect"].String(),
	}
	for _, reject := range c.config.Hooks.RejectQueries {
		rejected := false
		c.ignoring(e, func() { rejected = reject(q) })
		if rejected {
			return
		}
	}
	for _, redact := range c.config.Hooks.RedactQueries {
		c.ignoring(e, func() { redact(q) })
	}

	at, stage := r.Time.Add(-duration), e.currentStage()
	e.mu.Lock()
	e.count.Queries++
	e.mu.Unlock()
	group := hashing.XXH128(q.Connection + "," + queryGroup(q.SQL))
	e.write(func() any {
		return queryRecord{
			V: 1, T: "query", Timestamp: timestampOf(at),
			executionFields: e.fields(group, stage),
			SQL:             restrict(q.SQL, mediumText),
			File:            restrict(q.File, tinyText),
			Line:            q.Line,
			Duration:        micros(q.Duration),
			Connection:      restrict(q.Connection, tinyText),
			ConnectionType:  q.ConnectionType,
		}
	})
}

// queryGroup collapses the lists of placeholders in in (...) and values
// (...) clauses, so the same query with more values groups together, as
// QuerySensor does.
func queryGroup(sql string) string {
	sql = inList.ReplaceAllString(sql, "in (...?)")
	if strings.Contains(sql, "insert") {
		sql = valuesList.ReplaceAllString(sql, "values ...")
	}

	return sql
}

// cacheEvent records a cache event from Laravel's cache lines.
func (c *Core) cacheEvent(e *execution, r slog.Record, attrs map[string]slog.Value) {
	if c.config.Filtering.IgnoreCacheEvents {
		return
	}
	var kind string
	switch r.Message {
	case "cache hit":
		kind = "hit"
	case "cache missed":
		kind = "miss"
	case "cache written":
		kind = "write"
	case "cache forgotten":
		kind = "delete"
	default:
		return
	}
	ev := &CacheEvent{Store: attrs["store"].String(), Key: attrs["key"].String(), Type: kind}
	for _, m := range c.rejectKeys {
		if m.matches(ev.Key) {
			return
		}
	}
	for _, reject := range c.config.Hooks.RejectCacheEvents {
		rejected := false
		c.ignoring(e, func() { rejected = reject(ev) })
		if rejected {
			return
		}
	}
	for _, redact := range c.config.Hooks.RedactCacheEvents {
		c.ignoring(e, func() { redact(ev) })
	}

	at, stage := r.Time, e.currentStage()
	e.mu.Lock()
	e.count.CacheEvents++
	e.mu.Unlock()
	group := hashing.XXH128(ev.Store + "," + ev.Key)
	e.write(func() any {
		return cacheEventRecord{
			V: 1, T: "cache-event", Timestamp: timestampOf(at),
			executionFields: e.fields(group, stage),
			Store:           restrict(ev.Store, tinyText),
			Key:             restrict(ev.Key, tinyText),
			Type:            ev.Type,
			Duration:        micros(ev.Duration),
			TTL:             int64(ev.TTL / time.Second),
		}
	})
}

// mail records an email from Laravel's mail line.
func (c *Core) mail(e *execution, r slog.Record, attrs map[string]slog.Value) {
	if c.config.Filtering.IgnoreMail {
		return
	}
	m := &Mail{Mailer: attrs["mailer"].String(), Class: attrs["mailable"].String()}
	if !has(attrs, "mailable") {
		m.Class = ""
	}
	c.recordMail(e, r.Time, m)
}

func (c *Core) recordMail(e *execution, at time.Time, m *Mail) {
	for _, reject := range c.config.Hooks.RejectMail {
		rejected := false
		c.ignoring(e, func() { rejected = reject(m) })
		if rejected {
			return
		}
	}
	for _, redact := range c.config.Hooks.RedactMail {
		c.ignoring(e, func() { redact(m) })
	}

	stage := e.currentStage()
	e.mu.Lock()
	e.count.Mail++
	e.mu.Unlock()
	group := hashing.XXH128(m.Class)
	e.write(func() any {
		return mailRecord{
			V: 1, T: "mail", Timestamp: timestampOf(at),
			executionFields: e.fields(group, stage),
			Mailer:          restrict(m.Mailer, tinyText),
			Class:           restrict(m.Class, tinyText),
			Subject:         restrict(m.Subject, tinyText),
			To:              m.To,
			CC:              m.CC,
			BCC:             m.BCC,
			Attachments:     m.Attachments,
			Duration:        micros(m.Duration),
			Failed:          m.Failed,
		}
	})
}

// outgoingRequest records an outgoing request from the HTTP client's line,
// "GET https://api.example.com/rates 200".
func (c *Core) outgoingRequest(e *execution, r slog.Record, attrs map[string]slog.Value) {
	if c.config.Filtering.IgnoreOutgoingRequests || !has(attrs, "status") {
		return
	}
	method, rest, _ := strings.Cut(r.Message, " ")
	target := rest
	if i := strings.LastIndexByte(rest, ' '); i >= 0 {
		target = rest[:i]
	}
	duration := milliseconds(float(attrs, "duration_ms"))
	c.recordOutgoingRequest(e, r.Time.Add(-duration), &OutgoingRequest{
		Method:     method,
		URL:        target,
		Duration:   duration,
		StatusCode: int(float(attrs, "status")),
	})
}

func (c *Core) recordOutgoingRequest(e *execution, at time.Time, o *OutgoingRequest) {
	if u, err := url.Parse(o.URL); err == nil && u.User != nil {
		u.User = nil
		o.URL = u.String()
	}
	for _, reject := range c.config.Hooks.RejectOutgoingRequests {
		rejected := false
		c.ignoring(e, func() { rejected = reject(o) })
		if rejected {
			return
		}
	}
	for _, redact := range c.config.Hooks.RedactOutgoingRequests {
		c.ignoring(e, func() { redact(o) })
	}

	host := ""
	if u, err := url.Parse(o.URL); err == nil {
		host = u.Hostname()
	}
	stage := e.currentStage()
	e.mu.Lock()
	e.count.OutgoingRequests++
	e.mu.Unlock()
	group := hashing.XXH128(host)
	e.write(func() any {
		return outgoingRequestRecord{
			V: 1, T: "outgoing-request", Timestamp: timestampOf(at),
			executionFields: e.fields(group, stage),
			Host:            restrict(host, tinyText),
			Method:          restrict(o.Method, tinyText),
			URL:             restrict(o.URL, text),
			Duration:        micros(o.Duration),
			RequestSize:     o.RequestSize,
			ResponseSize:    o.ResponseSize,
			StatusCode:      o.StatusCode,
		}
	})
}

// commandFinished records a command from Laravel's "command finished" line
// and sends its records.
func (c *Core) commandFinished(e *execution, r slog.Record, attrs map[string]slog.Value) {
	if e.source != sourceCommand {
		return
	}
	duration := milliseconds(float(attrs, "duration_ms"))
	exitCode := int(float(attrs, "exit_code"))
	if exitCode < 0 || exitCode > 255 {
		exitCode = 255
	}
	line := e.name
	if len(os.Args) > 1 && slices.Contains(os.Args[1:], e.name) {
		line = strings.Join(os.Args[1:], " ")
	}
	cmd := &Command{Class: e.name, Name: e.name, Command: line, ExitCode: exitCode, Duration: duration}
	for _, redact := range c.config.Hooks.RedactCommands {
		c.ignoring(e, func() { redact(cmd) })
	}

	started := r.Time.Add(-duration)
	e.mu.Lock()
	e.started = started
	e.mu.Unlock()
	e.enter(stageEnd, r.Time)
	count := e.snapshot()
	count.Context = e.serializedContext(e.ctx)
	e.write(func() any {
		return commandRecord{
			V: 1, T: "command", Timestamp: timestampOf(started),
			Deploy: c.deploy, Server: c.server,
			Group:    hashing.XXH128(cmd.Name),
			TraceID:  e.trace,
			Class:    cmd.Class,
			Name:     cmd.Name,
			Command:  cmd.Command,
			ExitCode: cmd.ExitCode,
			Duration: micros(cmd.Duration),
			Action:   micros(cmd.Duration),
			counters: count,
		}
	})
	e.finish()

	c.mu.Lock()
	if c.commands[e.name] == e {
		delete(c.commands, e.name)
	}
	c.mu.Unlock()
}

// log records a log line.
func (c *Core) log(ctx context.Context, e *execution, r slog.Record, handlerAttrs []slog.Attr, _ map[string]slog.Value) {
	var own []slog.Attr
	r.Attrs(func(a slog.Attr) bool {
		own = append(own, a)

		return true
	})
	context := attrsJSON(append(slices.Clip(handlerAttrs), own...))
	extra := attrsJSON(log.Attrs(ctx))

	stage := e.currentStage()
	e.mu.Lock()
	e.count.Logs++
	e.mu.Unlock()
	at, level, message := r.Time, psrLevel(r.Level), r.Message
	e.write(func() any {
		return logRecord{
			V: 1, T: "log", Timestamp: timestampOf(at),
			executionFields: e.fields("", stage),
			Level:           restrict(level, tinyText),
			Message:         restrict(message, text),
			Context:         restrict(context, text),
			Extra:           restrict(extra, text),
		}
	})
}

// attrsJSON encodes attrs as a JSON object.
func attrsJSON(attrs []slog.Attr) string {
	encoded, err := encode(attrsMap(attrs))
	if err != nil {
		return `{"_nightwatch_error":"Failed to serialize context"}`
	}

	return encoded
}

func attrsMap(attrs []slog.Attr) map[string]any {
	m := make(map[string]any, len(attrs))
	for _, a := range attrs {
		if a.Key == "" && a.Value.Kind() != slog.KindGroup {
			continue
		}
		v := a.Value.Resolve()
		if v.Kind() == slog.KindGroup {
			group := attrsMap(v.Group())
			if a.Key == "" {
				for k, gv := range group {
					m[k] = gv
				}

				continue
			}
			m[a.Key] = group

			continue
		}
		m[a.Key] = valueOf(v)
	}

	return m
}

func valueOf(v slog.Value) any {
	switch v.Kind() {
	case slog.KindString:
		return v.String()
	case slog.KindInt64:
		return v.Int64()
	case slog.KindUint64:
		return v.Uint64()
	case slog.KindFloat64:
		return v.Float64()
	case slog.KindBool:
		return v.Bool()
	case slog.KindDuration:
		return v.Duration().String()
	case slog.KindTime:
		return v.Time().Format(time.RFC3339Nano)
	default:
		switch a := v.Any().(type) {
		case error:
			return a.Error()
		case fmt.Stringer:
			return a.String()
		case json.Marshaler:
			return a
		default:
			if _, err := json.Marshal(a); err != nil {
				return fmt.Sprint(a)
			}

			return a
		}
	}
}

// serializedContext encodes the values ctx carries for log lines, as
// RecordsContext does with Laravel's Context.
func (e *execution) serializedContext(ctx context.Context) string {
	if ctx == nil {
		return "{}"
	}

	return restrict(attrsJSON(log.Attrs(ctx)), text)
}

// rootPackage is how the runtime names the go.laravel.com package in
// function names, with its dots escaped.
const rootPackage = "go%2elaravel%2ecom"
