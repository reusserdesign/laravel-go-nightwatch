package nightwatch

import (
	"cmp"
	"io/fs"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"

	"go.laravel.com/config"

	"github.com/reusserdesign/laravel-go-nightwatch/internal/address"
)

// Config is the package's settings, read from the environment variables
// that laravel/nightwatch's config/nightwatch.php reads.
type Config struct {
	// Enabled turns Nightwatch on: NIGHTWATCH_ENABLED, true unless set.
	Enabled bool
	// Token is NIGHTWATCH_TOKEN, the environment's token from Nightwatch.
	Token string
	// Deployment names the deploy records belong to: NIGHTWATCH_DEPLOY, or
	// LARAVEL_CLOUD_DEPLOY_UUID, FORGE_DEPLOY_COMMIT, or VAPOR_COMMIT_HASH.
	Deployment string
	// Server names this machine: NIGHTWATCH_SERVER, or the hostname.
	Server string
	// CaptureExceptionSourceCode adds the lines around each frame of an
	// exception that is in the application:
	// NIGHTWATCH_CAPTURE_EXCEPTION_SOURCE_CODE, true unless set.
	CaptureExceptionSourceCode bool
	// CaptureRequestPayload keeps the input of requests that fail with a
	// 500: NIGHTWATCH_CAPTURE_REQUEST_PAYLOAD, false unless set.
	CaptureRequestPayload bool
	// RedactPayloadFields are input fields whose values are replaced by
	// their length: NIGHTWATCH_REDACT_PAYLOAD_FIELDS, comma separated,
	// _token,password,password_confirmation unless set.
	RedactPayloadFields []string
	// RedactHeaders are request headers whose values are replaced by their
	// length: NIGHTWATCH_REDACT_HEADERS, comma separated,
	// Authorization,Cookie,Proxy-Authorization,X-XSRF-TOKEN unless set.
	RedactHeaders []string

	// Sampling is the share of each kind of execution to keep.
	Sampling SampleRates
	// Filtering turns off kinds of records.
	Filtering Filtering
	// Ingest is how the application reaches the local agent.
	Ingest Ingest

	// BaseURL is Nightwatch's address, which the agent and nightwatch:deploy
	// use: NIGHTWATCH_BASE_URL, https://nightwatch.laravel.com unless set.
	BaseURL string
	// AgentLogLevel is NIGHTWATCH_AGENT_LOG_LEVEL: verbose, error, or
	// critical for silent.
	AgentLogLevel string

	// Hooks reject or redact records before they are sent.
	Hooks Hooks
	// HandleUnrecoverableErrors receives the errors Nightwatch can't recover
	// from, such as an agent that isn't running, as
	// Nightwatch::handleUnrecoverableExceptionsUsing does. They are dropped
	// unless set.
	HandleUnrecoverableErrors func(err error)
}

// SampleRates are the shares, from 0 to 1, of each kind of execution whose
// records are sent.
type SampleRates struct {
	// Requests is NIGHTWATCH_REQUEST_SAMPLE_RATE, 1 unless set.
	Requests float64
	// Commands is NIGHTWATCH_COMMAND_SAMPLE_RATE, 1 unless set.
	Commands float64
	// Exceptions is NIGHTWATCH_EXCEPTION_SAMPLE_RATE, 1 unless set: the
	// share of unsampled executions that are sent anyway when they report
	// an exception.
	Exceptions float64
	// ScheduledTasks is NIGHTWATCH_SCHEDULED_TASK_SAMPLE_RATE, 1 unless set.
	ScheduledTasks float64
}

// Filtering turns off kinds of records.
type Filtering struct {
	// IgnoreCacheEvents is NIGHTWATCH_IGNORE_CACHE_EVENTS.
	IgnoreCacheEvents bool
	// IgnoreMail is NIGHTWATCH_IGNORE_MAIL.
	IgnoreMail bool
	// IgnoreNotifications is NIGHTWATCH_IGNORE_NOTIFICATIONS.
	IgnoreNotifications bool
	// IgnoreOutgoingRequests is NIGHTWATCH_IGNORE_OUTGOING_REQUESTS.
	IgnoreOutgoingRequests bool
	// IgnoreQueries is NIGHTWATCH_IGNORE_QUERIES.
	IgnoreQueries bool
	// LogLevel is the lowest level of log records sent:
	// NIGHTWATCH_LOG_LEVEL, or else LOG_LEVEL's.
	LogLevel slog.Level
}

// Ingest is how the application reaches the local agent.
type Ingest struct {
	// URI is where the agent listens: NIGHTWATCH_INGEST_URI, 127.0.0.1:2407
	// unless set. A host and port, or a Unix domain socket written as
	// unix:///path/to/nightwatch.sock or, relative to the application's
	// base path, unix:storage/nightwatch.sock.
	URI string
	// SocketMode is the permissions the agent gives a socket file:
	// NIGHTWATCH_INGEST_SOCKET_MODE in octal, such as 660. Unset, the
	// socket gets the process's default permissions.
	SocketMode fs.FileMode
	// Timeout limits waiting for the agent's answer:
	// NIGHTWATCH_INGEST_TIMEOUT in seconds, 0.5 unless set.
	Timeout time.Duration
	// ConnectionTimeout limits connecting to the agent:
	// NIGHTWATCH_INGEST_CONNECTION_TIMEOUT in seconds, 0.5 unless set.
	ConnectionTimeout time.Duration
	// EventBuffer is how many records an execution buffers before it sends
	// them early: NIGHTWATCH_INGEST_EVENT_BUFFER, 500 unless set.
	EventBuffer int
}

func configFromEnv(env *config.Env, app *config.Config) Config {
	server := env.String("NIGHTWATCH_SERVER", "")
	if server == "" {
		server, _ = os.Hostname()
	}
	logLevel := slog.LevelDebug
	if app != nil {
		logLevel = app.Log.Level
	}
	if value, ok := env.Lookup("NIGHTWATCH_LOG_LEVEL"); ok && value != "" {
		if level, ok := parseLevel(value); ok {
			logLevel = level
		}
	}

	return Config{
		Enabled: env.Bool("NIGHTWATCH_ENABLED", true),
		Token:   env.String("NIGHTWATCH_TOKEN", ""),
		Deployment: cmp.Or(
			env.String("NIGHTWATCH_DEPLOY", ""),
			env.String("LARAVEL_CLOUD_DEPLOY_UUID", ""),
			env.String("FORGE_DEPLOY_COMMIT", ""),
			env.String("VAPOR_COMMIT_HASH", ""),
		),
		Server:                     server,
		CaptureExceptionSourceCode: env.Bool("NIGHTWATCH_CAPTURE_EXCEPTION_SOURCE_CODE", true),
		CaptureRequestPayload:      env.Bool("NIGHTWATCH_CAPTURE_REQUEST_PAYLOAD", false),
		RedactPayloadFields:        list(env.String("NIGHTWATCH_REDACT_PAYLOAD_FIELDS", "_token,password,password_confirmation")),
		RedactHeaders:              list(env.String("NIGHTWATCH_REDACT_HEADERS", "Authorization,Cookie,Proxy-Authorization,X-XSRF-TOKEN")),
		Sampling: SampleRates{
			Requests:       env.Value("NIGHTWATCH_REQUEST_SAMPLE_RATE", 1.0, parseFloat),
			Commands:       env.Value("NIGHTWATCH_COMMAND_SAMPLE_RATE", 1.0, parseFloat),
			Exceptions:     env.Value("NIGHTWATCH_EXCEPTION_SAMPLE_RATE", 1.0, parseFloat),
			ScheduledTasks: env.Value("NIGHTWATCH_SCHEDULED_TASK_SAMPLE_RATE", 1.0, parseFloat),
		},
		Filtering: Filtering{
			IgnoreCacheEvents:      env.Bool("NIGHTWATCH_IGNORE_CACHE_EVENTS", false),
			IgnoreMail:             env.Bool("NIGHTWATCH_IGNORE_MAIL", false),
			IgnoreNotifications:    env.Bool("NIGHTWATCH_IGNORE_NOTIFICATIONS", false),
			IgnoreOutgoingRequests: env.Bool("NIGHTWATCH_IGNORE_OUTGOING_REQUESTS", false),
			IgnoreQueries:          env.Bool("NIGHTWATCH_IGNORE_QUERIES", false),
			LogLevel:               logLevel,
		},
		Ingest: Ingest{
			URI:               env.String("NIGHTWATCH_INGEST_URI", "127.0.0.1:2407"),
			SocketMode:        env.Value("NIGHTWATCH_INGEST_SOCKET_MODE", fs.FileMode(0), address.ParseMode),
			Timeout:           env.Value("NIGHTWATCH_INGEST_TIMEOUT", 500*time.Millisecond, parseSeconds),
			ConnectionTimeout: env.Value("NIGHTWATCH_INGEST_CONNECTION_TIMEOUT", 500*time.Millisecond, parseSeconds),
			EventBuffer:       env.Int("NIGHTWATCH_INGEST_EVENT_BUFFER", 500),
		},
		BaseURL:       env.String("NIGHTWATCH_BASE_URL", "https://nightwatch.laravel.com"),
		AgentLogLevel: env.String("NIGHTWATCH_AGENT_LOG_LEVEL", ""),
	}
}

func list(value string) []string {
	var items []string
	for item := range strings.SplitSeq(value, ",") {
		if item = strings.TrimSpace(item); item != "" {
			items = append(items, item)
		}
	}

	return items
}

func parseFloat(value string) (float64, error) {
	return strconv.ParseFloat(strings.TrimSpace(value), 64)
}

// parseSeconds reads a number of seconds, such as 0.5.
func parseSeconds(value string) (time.Duration, error) {
	secs, err := parseFloat(value)
	if err != nil {
		return 0, err
	}

	return time.Duration(secs * float64(time.Second)), nil
}

// parseLevel reads a PSR-3 level name.
func parseLevel(value string) (slog.Level, bool) {
	value, _, _ = strings.Cut(value, ",")
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "debug":
		return slog.LevelDebug, true
	case "info", "notice":
		return slog.LevelInfo, true
	case "warning", "warn":
		return slog.LevelWarn, true
	case "error":
		return slog.LevelError, true
	case "critical":
		return slog.LevelError + 1, true
	case "alert":
		return slog.LevelError + 4, true
	case "emergency":
		return slog.LevelError + 8, true
	default:
		return 0, false
	}
}

// psrLevel names level as Monolog's toPsrLogLevel does.
func psrLevel(level slog.Level) string {
	switch {
	case level < slog.LevelInfo:
		return "debug"
	case level < slog.LevelWarn:
		return "info"
	case level < slog.LevelError:
		return "warning"
	case level == slog.LevelError:
		return "error"
	case level < slog.LevelError+4:
		return "critical"
	case level < slog.LevelError+8:
		return "alert"
	default:
		return "emergency"
	}
}
