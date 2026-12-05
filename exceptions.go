package nightwatch

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/reusserdesign/laravel-go-nightwatch/internal/hashing"
)

// failureLine is the error line Laravel logs for a failure just before it
// calls the report hooks, which holds what a Go error lacks: the location
// it failed at, its type, and a panic's stack.
type failureLine struct {
	message  string
	location string
	kind     string
	stack    string
}

func (e *execution) addFailure(r slog.Record, attrs map[string]slog.Value) {
	line := failureLine{message: r.Message}
	if v, ok := attrs["location"]; ok {
		line.location = v.String()
	}
	if v, ok := attrs["type"]; ok {
		line.kind = v.String()
	}
	if v, ok := attrs["stack"]; ok {
		line.stack = v.String()
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.failures = append(e.failures, line)
	if len(e.failures) > 10 {
		e.failures = e.failures[1:]
	}
}

// takeFailure removes and returns the latest failure line for message.
func (e *execution) takeFailure(message string) (failureLine, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for i := len(e.failures) - 1; i >= 0; i-- {
		if e.failures[i].message == message {
			line := e.failures[i]
			e.failures = slices.Delete(e.failures, i, i+1)

			return line, true
		}
	}

	return failureLine{}, false
}

// report is the report hook: it records every error Laravel reports.
func (c *Core) report(ctx context.Context, err error) {
	if err == nil || !c.config.Enabled {
		return
	}
	e := c.executionOf(ctx)
	if e == nil {
		return
	}
	c.rememberUser(ctx, e)
	c.recordException(e, err, handledByStack(), 2)
}

// handledByStack reports whether the error being reported was reported by
// the application, with r.Report or laravel.Report, rather than failing a
// request, job, task, or command, as laravel/nightwatch looks for a call to
// report() in the backtrace.
func handledByStack() bool {
	pcs := make([]uintptr, 48)
	frames := runtime.CallersFrames(pcs[:runtime.Callers(2, pcs)])
	handled := false
	for {
		frame, more := frames.Next()
		switch {
		case strings.HasSuffix(frame.Function, ".ReportFailure"):
			return false
		case frame.Function == "go.laravel.com/web.(*Request).Report", frame.Function == "go.laravel.com.Report", frame.Function == rootPackage+".Report":
			handled = true
		}
		if !more {
			return handled
		}
	}
}

// recordException builds and writes an exception record, as Core::report
// does: an unsampled execution is sampled again at the exception rate, and
// an unhandled exception in a sampled one is sent at once.
func (c *Core) recordException(e *execution, err error, handled bool, skip int) {
	e.mu.Lock()
	sampling, paused := e.sampling, e.paused
	e.mu.Unlock()
	if paused {
		return
	}
	if !sampling {
		e.sample(c.config.Sampling.Exceptions)
	}

	at := time.Now()
	failure, logged := e.takeFailure(err.Error())
	ex := &Exception{
		Class:   cmpOr(failure.kind, fmt.Sprintf("%T", err)),
		Message: err.Error(),
		Code:    "0",
		Handled: handled,
	}
	var stack []frame
	switch {
	case logged && failure.stack != "":
		stack = parseStack(failure.stack)
	case handled:
		stack = c.callers(skip + 1)
	}
	switch {
	case logged && failure.location != "":
		ex.File, ex.Line = splitLocation(failure.location)
	case len(stack) > 0:
		ex.File, ex.Line = c.firstApplicationFrame(stack)
	}
	file := ex.File
	ex.File = c.normalizeFile(ex.File)

	for _, redact := range c.config.Hooks.RedactExceptions {
		c.ignoring(e, func() { redact(ex) })
	}

	trace := c.serializeTrace(file, ex.Line, stack)
	stage := e.currentStage()
	e.mu.Lock()
	e.count.Exceptions++
	if !ex.Handled {
		e.count.ExceptionPreview = ex.Message
	}
	sampling = e.sampling
	e.mu.Unlock()

	group := hashing.XXH128(ex.Class + "," + ex.Code + "," + ex.File + "," + strconv.Itoa(ex.Line))
	record := func() any {
		return exceptionRecord{
			V: 3, T: "exception", Timestamp: timestampOf(at),
			executionFields: e.fields(group, stage),
			Class:           restrict(ex.Class, text),
			File:            restrict(ex.File, text),
			Line:            ex.Line,
			Message:         restrict(ex.Message, text),
			Code:            restrict(ex.Code, text),
			Trace:           restrict(trace, mediumText),
			Handled:         ex.Handled,
			PHPVersion:      goVersion(),
			LaravelVersion:  laravelVersion(),
		}
	}
	if sampling && !ex.Handled {
		e.writeNow(record)

		return
	}
	e.write(record)
}

func cmpOr(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}

	return ""
}

// splitLocation splits file:line.
func splitLocation(location string) (string, int) {
	i := strings.LastIndexByte(location, ':')
	if i < 0 {
		return location, 0
	}
	line, err := strconv.Atoi(location[i+1:])
	if err != nil {
		return location, 0
	}

	return location[:i], line
}

// frame is one frame of a stack.
type frame struct {
	function string
	file     string
	line     int
}

// callers returns the current stack above skip, without the runtime's and
// Nightwatch's own frames.
func (c *Core) callers(skip int) []frame {
	pcs := make([]uintptr, 64)
	frames := runtime.CallersFrames(pcs[:runtime.Callers(skip+1, pcs)])
	var stack []frame
	for {
		f, more := frames.Next()
		if f.Function != "" && !strings.HasPrefix(f.Function, "runtime.") &&
			!strings.HasPrefix(f.Function, "github.com/reusserdesign/laravel-go-nightwatch.") {
			stack = append(stack, frame{function: f.Function, file: f.File, line: f.Line})
		}
		if !more {
			return stack
		}
	}
}

// parseStack reads a goroutine stack as runtime/debug.Stack writes it.
func parseStack(stack string) []frame {
	var frames []frame
	lines := strings.Split(stack, "\n")
	for i := 0; i+1 < len(lines); i++ {
		function := strings.TrimSpace(lines[i])
		location := lines[i+1]
		if function == "" || strings.HasPrefix(function, "goroutine ") || !strings.HasPrefix(location, "\t") {
			continue
		}
		location = strings.TrimSpace(location)
		if j := strings.LastIndex(location, " +0x"); j >= 0 {
			location = location[:j]
		}
		if p := strings.LastIndexByte(function, '('); p > 0 {
			function = function[:p]
		}
		file, line := splitLocation(location)
		if !strings.HasPrefix(function, "runtime.") && !strings.HasPrefix(function, "panic") {
			frames = append(frames, frame{function: function, file: file, line: line})
		}
		i++
	}

	return frames
}

// firstApplicationFrame returns the first frame outside Laravel and the
// standard library, or else the first frame.
func (c *Core) firstApplicationFrame(stack []frame) (string, int) {
	for _, f := range stack {
		if c.isApplicationFile(f.file) {
			return f.file, f.line
		}
	}
	for _, f := range stack {
		if !strings.HasPrefix(f.function, "go.laravel.com") && !strings.HasPrefix(f.function, rootPackage) {
			return f.file, f.line
		}
	}

	return stack[0].file, stack[0].line
}

// isApplicationFile reports whether file is in the application's own code.
func (c *Core) isApplicationFile(file string) bool {
	return c.root != "" && strings.HasPrefix(file, c.root+"/") && !strings.Contains(file, "/vendor/")
}

// serializeTrace encodes the stack as ExceptionSensor does: the failure's
// location first, then each frame, with the source around frames in the
// application when CaptureExceptionSourceCode is set.
func (c *Core) serializeTrace(file string, line int, stack []frame) string {
	type traceFrame struct {
		File   string          `json:"file"`
		Source string          `json:"source"`
		Code   json.RawMessage `json:"code"`
	}
	captured := 0
	code := func(file string, line int) json.RawMessage {
		if !c.config.CaptureExceptionSourceCode || captured >= 10 || line <= 0 || !c.isApplicationFile(file) {
			return json.RawMessage("null")
		}
		excerpt := sourceExcerpt(file, line, 5)
		if excerpt == nil {
			return json.RawMessage("null")
		}
		captured++

		return excerpt
	}
	location := func(file string, line int) string {
		if line > 0 {
			return c.normalizeFile(file) + ":" + strconv.Itoa(line)
		}

		return c.normalizeFile(file)
	}

	frames := []traceFrame{{File: location(file, line), Source: "", Code: code(file, line)}}
	for _, f := range stack {
		frames = append(frames, traceFrame{File: location(f.file, f.line), Source: f.function + "()", Code: code(f.file, f.line)})
	}
	encoded, err := encode(frames)
	if err != nil {
		return "[]"
	}

	return encoded
}

// sourceExcerpt returns the lines around line as a JSON object keyed by
// line number, in order.
func sourceExcerpt(file string, line, context int) json.RawMessage {
	f, err := os.Open(file)
	if err != nil {
		return nil
	}
	defer f.Close()
	var buf bytes.Buffer
	buf.WriteByte('{')
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 64*1024), 1<<20)
	first := max(1, line-context)
	wrote := false
	for n := 1; scanner.Scan() && n <= line+context; n++ {
		if n < first {
			continue
		}
		if wrote {
			buf.WriteByte(',')
		}
		key, _ := json.Marshal(strconv.Itoa(n))
		value, _ := encode(strings.TrimRight(scanner.Text(), "\r\n"))
		buf.Write(key)
		buf.WriteByte(':')
		buf.WriteString(value)
		wrote = true
	}
	if !wrote {
		return nil
	}
	buf.WriteByte('}')

	return buf.Bytes()
}

// goVersion fills the php_version field with the Go version, such as
// 1.27.4.
func goVersion() string {
	return strings.TrimPrefix(runtime.Version(), "go")
}
