package nightwatch

import (
	"net/http"
	"time"
)

// Hooks reject or redact records before they are sent, as Nightwatch's
// rejectQueries, redactRequests, and similar methods do. A reject hook that
// returns true drops the record. A redact hook changes the record in place.
// Hooks run with Nightwatch paused, so their own work isn't recorded.
//
//	nightwatch.New[models.User](func(cfg *nightwatch.Config) {
//		cfg.Hooks.RejectQueries = append(cfg.Hooks.RejectQueries, func(q *nightwatch.Query) bool {
//			return strings.Contains(q.SQL, "jobs")
//		})
//		cfg.Hooks.RedactRequests = append(cfg.Hooks.RedactRequests, func(r *nightwatch.Request) {
//			r.IP = ""
//		})
//	})
type Hooks struct {
	RejectCacheEvents      []func(e *CacheEvent) bool
	RejectMail             []func(m *Mail) bool
	RejectNotifications    []func(n *Notification) bool
	RejectOutgoingRequests []func(r *OutgoingRequest) bool
	RejectQueries          []func(q *Query) bool
	RejectQueuedJobs       []func(j *QueuedJob) bool

	// RejectCacheKeys drops cache events whose key matches one of these
	// regular expressions, or equals one of them when it isn't one.
	RejectCacheKeys []string
	// CaptureDefaultVendorCacheKeys keeps the cache events of keys that
	// frameworks and packages use themselves, which [DefaultVendorCacheKeys]
	// lists and which are dropped unless set.
	CaptureDefaultVendorCacheKeys bool
	// CaptureDefaultVendorCommands keeps the commands that
	// [DefaultVendorCommands] lists, which aren't sampled unless set.
	CaptureDefaultVendorCommands bool

	RedactCacheEvents      []func(e *CacheEvent)
	RedactCommands         []func(c *Command)
	RedactExceptions       []func(e *Exception)
	RedactMail             []func(m *Mail)
	RedactOutgoingRequests []func(r *OutgoingRequest)
	RedactQueries          []func(q *Query)
	RedactRequests         []func(r *Request)
}

// DefaultVendorCacheKeys are the patterns of cache keys that are dropped
// unless [Hooks.CaptureDefaultVendorCacheKeys] is set.
func DefaultVendorCacheKeys() []string {
	return []string{
		`(^laravel_vapor_job_attemp(t?)s:)`,
		`^illuminate:`,
		`^framework/schedule`,
		`^laravel:pulse:`,
		`^laravel:reverb:`,
		`^nova`,
		`^telescope:`,
		`^livewire-checksum-failures:`,
	}
}

// DefaultVendorCommands are the commands that aren't sampled unless
// [Hooks.CaptureDefaultVendorCommands] is set: Laravel's, Horizon's, and
// Nightwatch's own housekeeping.
func DefaultVendorCommands() []string {
	return []string{
		"auth:clear-resets",
		"config:cache",
		"horizon:snapshot",
		"horizon:status",
		"horizon:supervisor",
		"inertia:start-ssr",
		"invoke-serialized-closure",
		"model:prune",
		"nightwatch:agent",
		"nightwatch:status",
		"octane:status",
		"queue:monitor",
		"reverb:start",
		"schedule:list",
	}
}

// Request is a request record, for hooks.
type Request struct {
	Method       string
	URL          string
	RouteName    string
	RouteMethods []string
	RouteDomain  string
	RoutePath    string
	RouteAction  string
	IP           string
	Duration     time.Duration
	StatusCode   int
	RequestSize  int64
	ResponseSize int64
	// Headers are the request's headers, before RedactHeaders applies.
	Headers http.Header
	// Payload is the request's input, which is only sent for a 500 when
	// CaptureRequestPayload is set.
	Payload map[string]any
}

// Query is a query record, for hooks.
type Query struct {
	SQL        string
	File       string
	Line       int
	Duration   time.Duration
	Connection string
	// ConnectionType is read or write, or empty when unknown.
	ConnectionType string
}

// CacheEvent is a cache event record, for hooks.
type CacheEvent struct {
	Store string
	Key   string
	// Type is hit, miss, write, write-failure, delete, or delete-failure.
	Type     string
	Duration time.Duration
	TTL      time.Duration
}

// Command is a command record, for hooks.
type Command struct {
	Class    string
	Name     string
	Command  string
	ExitCode int
	Duration time.Duration
}

// Exception is an exception record, for hooks.
type Exception struct {
	Class   string
	Message string
	Code    string
	File    string
	Line    int
	Handled bool
}

// Mail is a mail record, for hooks.
type Mail struct {
	Mailer      string
	Class       string
	Subject     string
	To          int
	CC          int
	BCC         int
	Attachments int
	Duration    time.Duration
	Failed      bool
}

// Notification is a notification record, for hooks.
type Notification struct {
	Channel  string
	Class    string
	Duration time.Duration
}

// OutgoingRequest is an outgoing request record, for hooks.
type OutgoingRequest struct {
	Method       string
	URL          string
	Duration     time.Duration
	RequestSize  int64
	ResponseSize int64
	StatusCode   int
}

// QueuedJob is a queued job record, for hooks.
type QueuedJob struct {
	JobID      string
	Name       string
	Connection string
	Queue      string
	Duration   time.Duration
}

// UserDetails describe the authenticated user in the user record: the
// user's name and a username such as an email address.
type UserDetails struct {
	Name     string
	Username string
}
