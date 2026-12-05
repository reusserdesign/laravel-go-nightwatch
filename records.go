package nightwatch

import (
	"strconv"
	"strings"
	"time"
)

// timestamp is a Unix time in seconds with microseconds, which encodes as
// PHP's microtime(true) does with JSON_PRESERVE_ZERO_FRACTION.
type timestamp float64

func timestampOf(t time.Time) timestamp {
	return timestamp(float64(t.UnixMicro()) / 1e6)
}

func (t timestamp) MarshalJSON() ([]byte, error) {
	text := strconv.FormatFloat(float64(t), 'f', -1, 64)
	if !strings.ContainsAny(text, ".eE") {
		text += ".0"
	}

	return []byte(text), nil
}

// micros returns d in whole microseconds, the unit of every duration
// Nightwatch records.
func micros(d time.Duration) int64 {
	if d < 0 {
		return 0
	}

	return d.Round(time.Microsecond).Microseconds()
}

// Text limits, as laravel/nightwatch's Types\Str restricts strings to the
// sizes of MySQL's text columns.
const (
	tinyText   = 255
	text       = 65_535
	mediumText = 16_777_215
)

// restrict cuts value to at most length bytes.
func restrict(value string, length int) string {
	if len(value) > length {
		return value[:length]
	}

	return value
}

// counters are what an execution counts of the work it did.
type counters struct {
	Exceptions       int    `json:"exceptions"`
	Logs             int    `json:"logs"`
	Queries          int    `json:"queries"`
	LazyLoads        int    `json:"lazy_loads"`
	JobsQueued       int    `json:"jobs_queued"`
	Mail             int    `json:"mail"`
	Notifications    int    `json:"notifications"`
	OutgoingRequests int    `json:"outgoing_requests"`
	FilesRead        int    `json:"files_read"`
	FilesWritten     int    `json:"files_written"`
	CacheEvents      int    `json:"cache_events"`
	HydratedModels   int    `json:"hydrated_models"`
	PeakMemoryUsage  uint64 `json:"peak_memory_usage"`
	ExceptionPreview string `json:"exception_preview"`
	Context          string `json:"context"`
}

// The records below serialize with the keys and in the order that
// laravel/nightwatch's sensors write them.

type requestRecord struct {
	V            int       `json:"v"`
	T            string    `json:"t"`
	Timestamp    timestamp `json:"timestamp"`
	Deploy       string    `json:"deploy"`
	Server       string    `json:"server"`
	Group        string    `json:"_group"`
	TraceID      string    `json:"trace_id"`
	User         string    `json:"user"`
	Method       string    `json:"method"`
	URL          string    `json:"url"`
	RouteName    string    `json:"route_name"`
	RouteMethods []string  `json:"route_methods"`
	RouteDomain  string    `json:"route_domain"`
	RoutePath    string    `json:"route_path"`
	RouteAction  string    `json:"route_action"`
	IP           string    `json:"ip"`
	Duration     int64     `json:"duration"`
	StatusCode   int       `json:"status_code"`
	RequestSize  int64     `json:"request_size"`
	ResponseSize int64     `json:"response_size"`
	Bootstrap    int64     `json:"bootstrap"`
	BeforeMiddle int64     `json:"before_middleware"`
	Action       int64     `json:"action"`
	Render       int64     `json:"render"`
	AfterMiddle  int64     `json:"after_middleware"`
	Sending      int64     `json:"sending"`
	Terminating  int64     `json:"terminating"`
	counters
	Headers string `json:"headers"`
	Payload string `json:"payload"`
}

type commandRecord struct {
	V           int       `json:"v"`
	T           string    `json:"t"`
	Timestamp   timestamp `json:"timestamp"`
	Deploy      string    `json:"deploy"`
	Server      string    `json:"server"`
	Group       string    `json:"_group"`
	TraceID     string    `json:"trace_id"`
	Class       string    `json:"class"`
	Name        string    `json:"name"`
	Command     string    `json:"command"`
	ExitCode    int       `json:"exit_code"`
	Duration    int64     `json:"duration"`
	Bootstrap   int64     `json:"bootstrap"`
	Action      int64     `json:"action"`
	Terminating int64     `json:"terminating"`
	counters
}

type jobAttemptRecord struct {
	V          int       `json:"v"`
	T          string    `json:"t"`
	Timestamp  timestamp `json:"timestamp"`
	Deploy     string    `json:"deploy"`
	Server     string    `json:"server"`
	Group      string    `json:"_group"`
	TraceID    string    `json:"trace_id"`
	User       string    `json:"user"`
	JobID      string    `json:"job_id"`
	AttemptID  string    `json:"attempt_id"`
	Attempt    int       `json:"attempt"`
	Name       string    `json:"name"`
	Connection string    `json:"connection"`
	Queue      string    `json:"queue"`
	Status     string    `json:"status"`
	Duration   int64     `json:"duration"`
	counters
}

type scheduledTaskRecord struct {
	V                     int       `json:"v"`
	T                     string    `json:"t"`
	Timestamp             timestamp `json:"timestamp"`
	Deploy                string    `json:"deploy"`
	Server                string    `json:"server"`
	Group                 string    `json:"_group"`
	TraceID               string    `json:"trace_id"`
	Name                  string    `json:"name"`
	Cron                  string    `json:"cron"`
	Timezone              string    `json:"timezone"`
	RepeatSeconds         int       `json:"repeat_seconds"`
	WithoutOverlapping    bool      `json:"without_overlapping"`
	OnOneServer           bool      `json:"on_one_server"`
	RunInBackground       bool      `json:"run_in_background"`
	EvenInMaintenanceMode bool      `json:"even_in_maintenance_mode"`
	Status                string    `json:"status"`
	Duration              int64     `json:"duration"`
	counters
}

// executionFields are the fields every record of work inside an execution
// carries, after its type and timestamp.
type executionFields struct {
	Deploy           string `json:"deploy"`
	Server           string `json:"server"`
	Group            string `json:"_group,omitempty"`
	TraceID          string `json:"trace_id"`
	ExecutionSource  string `json:"execution_source"`
	ExecutionID      string `json:"execution_id"`
	ExecutionPreview string `json:"execution_preview"`
	ExecutionStage   string `json:"execution_stage"`
	User             string `json:"user"`
}

type queryRecord struct {
	V         int       `json:"v"`
	T         string    `json:"t"`
	Timestamp timestamp `json:"timestamp"`
	executionFields
	SQL            string `json:"sql"`
	File           string `json:"file"`
	Line           int    `json:"line"`
	Duration       int64  `json:"duration"`
	Connection     string `json:"connection"`
	ConnectionType string `json:"connection_type"`
}

type cacheEventRecord struct {
	V         int       `json:"v"`
	T         string    `json:"t"`
	Timestamp timestamp `json:"timestamp"`
	executionFields
	Store    string `json:"store"`
	Key      string `json:"key"`
	Type     string `json:"type"`
	Duration int64  `json:"duration"`
	TTL      int64  `json:"ttl"`
}

type exceptionRecord struct {
	V         int       `json:"v"`
	T         string    `json:"t"`
	Timestamp timestamp `json:"timestamp"`
	executionFields
	Class          string `json:"class"`
	File           string `json:"file"`
	Line           int    `json:"line"`
	Message        string `json:"message"`
	Code           string `json:"code"`
	Trace          string `json:"trace"`
	Handled        bool   `json:"handled"`
	PHPVersion     string `json:"php_version"`
	LaravelVersion string `json:"laravel_version"`
}

type logRecord struct {
	V         int       `json:"v"`
	T         string    `json:"t"`
	Timestamp timestamp `json:"timestamp"`
	executionFields
	Level   string `json:"level"`
	Message string `json:"message"`
	Context string `json:"context"`
	Extra   string `json:"extra"`
}

type mailRecord struct {
	V         int       `json:"v"`
	T         string    `json:"t"`
	Timestamp timestamp `json:"timestamp"`
	executionFields
	Mailer      string `json:"mailer"`
	Class       string `json:"class"`
	Subject     string `json:"subject"`
	To          int    `json:"to"`
	CC          int    `json:"cc"`
	BCC         int    `json:"bcc"`
	Attachments int    `json:"attachments"`
	Duration    int64  `json:"duration"`
	Failed      bool   `json:"failed"`
}

type notificationRecord struct {
	V         int       `json:"v"`
	T         string    `json:"t"`
	Timestamp timestamp `json:"timestamp"`
	executionFields
	Channel  string `json:"channel"`
	Class    string `json:"class"`
	Duration int64  `json:"duration"`
	Failed   bool   `json:"failed"`
}

type outgoingRequestRecord struct {
	V         int       `json:"v"`
	T         string    `json:"t"`
	Timestamp timestamp `json:"timestamp"`
	executionFields
	Host         string `json:"host"`
	Method       string `json:"method"`
	URL          string `json:"url"`
	Duration     int64  `json:"duration"`
	RequestSize  int64  `json:"request_size"`
	ResponseSize int64  `json:"response_size"`
	StatusCode   int    `json:"status_code"`
}

type queuedJobRecord struct {
	V         int       `json:"v"`
	T         string    `json:"t"`
	Timestamp timestamp `json:"timestamp"`
	executionFields
	JobID      string `json:"job_id"`
	Name       string `json:"name"`
	Connection string `json:"connection"`
	Queue      string `json:"queue"`
	Duration   int64  `json:"duration"`
}

type userRecord struct {
	V         int       `json:"v"`
	T         string    `json:"t"`
	Timestamp timestamp `json:"timestamp"`
	ID        string    `json:"id"`
	Name      string    `json:"name"`
	Username  string    `json:"username"`
}
