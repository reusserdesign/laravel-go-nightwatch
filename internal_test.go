package nightwatch

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"go.laravel.com/config"
)

func TestTimestampsKeepTheirFraction(t *testing.T) {
	for value, want := range map[timestamp]string{1733311111: "1733311111.0", 1733311111.123456: "1733311111.123456"} {
		got, _ := json.Marshal(value)
		if string(got) != want {
			t.Errorf("Marshal(%v) = %s, want %s", float64(value), got, want)
		}
	}
	if got := timestampOf(time.UnixMicro(1733311111000001)); float64(got) != 1733311111.000001 {
		t.Errorf("timestampOf = %v", float64(got))
	}
}

func TestEncodeLeavesSlashesAndHTMLAlone(t *testing.T) {
	got, _ := encode(map[string]string{"url": "https://example.com/<a>&é"})
	if got != `{"url":"https://example.com/<a>&é"}` {
		t.Errorf("encode = %s", got)
	}
}

func TestQueryGroupsCollapseLists(t *testing.T) {
	if got := queryGroup("select * from users where id in (?, ?, ?)"); got != "select * from users where id in (...?)" {
		t.Errorf("queryGroup = %q", got)
	}
	if got := queryGroup("insert into users (a, b) values (?, ?), (?, ?)"); got != "insert into users (a, b) values ..." {
		t.Errorf("queryGroup = %q", got)
	}
}

func TestHeaderRedaction(t *testing.T) {
	for in, want := range map[string]string{
		"Bearer abc":   "Bearer [3 bytes redacted]",
		"Custom token": "[12 bytes redacted]",
		"secret":       "[6 bytes redacted]",
	} {
		if got := redactAuthorization(in); got != want {
			t.Errorf("redactAuthorization(%q) = %q, want %q", in, got, want)
		}
	}
	if got := redactCookie("a=1; b=22"); got != "a=[1 bytes redacted]; b=[2 bytes redacted]" {
		t.Errorf("redactCookie = %q", got)
	}
	if got := redactCookie("broken"); got != "[6 bytes redacted]" {
		t.Errorf("redactCookie = %q", got)
	}
	c := newCore(Config{RedactHeaders: []string{"X-Api-Key"}}, "")
	got := c.headersJSON(http.Header{"X-Api-Key": {"abcd"}, "Accept": {"*/*"}})
	if got != `{"accept":["*/*"],"x-api-key":["[4 bytes redacted]"]}` {
		t.Errorf("headersJSON = %s", got)
	}
}

func TestConfigReadsTheEnvironment(t *testing.T) {
	env := config.NewEnv(map[string]string{
		"NIGHTWATCH_TOKEN":               "t",
		"NIGHTWATCH_REQUEST_SAMPLE_RATE": "0.25",
		"NIGHTWATCH_INGEST_TIMEOUT":      "1.5",
		"NIGHTWATCH_REDACT_HEADERS":      "A, B,",
		"NIGHTWATCH_LOG_LEVEL":           "warning",
		"FORGE_DEPLOY_COMMIT":            "abc",
		"NIGHTWATCH_IGNORE_QUERIES":      "true",
	})
	cfg := configFromEnv(env, nil)
	if !cfg.Enabled || cfg.Token != "t" || cfg.Sampling.Requests != 0.25 || cfg.Sampling.Commands != 1 ||
		cfg.Ingest.Timeout != 1500*time.Millisecond || cfg.Ingest.URI != "127.0.0.1:2407" || cfg.Ingest.EventBuffer != 500 ||
		strings.Join(cfg.RedactHeaders, "|") != "A|B" || cfg.Filtering.LogLevel != slog.LevelWarn ||
		cfg.Deployment != "abc" || !cfg.Filtering.IgnoreQueries || cfg.CaptureRequestPayload || !cfg.CaptureExceptionSourceCode {
		t.Errorf("config = %+v", cfg)
	}
}

func TestConfigReadsTheSocketMode(t *testing.T) {
	env := config.NewEnv(map[string]string{
		"NIGHTWATCH_INGEST_URI":         "unix:storage/nightwatch.sock",
		"NIGHTWATCH_INGEST_SOCKET_MODE": "0660",
	})
	cfg := configFromEnv(env, nil)
	if cfg.Ingest.URI != "unix:storage/nightwatch.sock" || cfg.Ingest.SocketMode != 0o660 || env.Err() != nil {
		t.Errorf("ingest = %+v, err = %v", cfg.Ingest, env.Err())
	}

	env = config.NewEnv(map[string]string{"NIGHTWATCH_INGEST_SOCKET_MODE": "rw-rw----"})
	if configFromEnv(env, nil); env.Err() == nil || !strings.Contains(env.Err().Error(), "NIGHTWATCH_INGEST_SOCKET_MODE") {
		t.Errorf("err = %v", env.Err())
	}
}

func TestARelativeSocketIsFoundFromTheBasePath(t *testing.T) {
	c := newCore(Config{Ingest: Ingest{URI: "unix:storage/nightwatch.sock"}}, "/srv/app/")
	if c.transport.network != "unix" || c.transport.address != "/srv/app/storage/nightwatch.sock" {
		t.Errorf("transport = %s %s", c.transport.network, c.transport.address)
	}
}

func TestPSRLevels(t *testing.T) {
	for level, want := range map[slog.Level]string{
		slog.LevelDebug: "debug", slog.LevelInfo: "info", slog.LevelWarn: "warning", slog.LevelError: "error",
		slog.LevelError + 1: "critical", slog.LevelError + 4: "alert", slog.LevelError + 8: "emergency",
	} {
		if got := psrLevel(level); got != want {
			t.Errorf("psrLevel(%v) = %s, want %s", level, got, want)
		}
	}
}

func TestParseStackReadsAPanicsStack(t *testing.T) {
	stack := "goroutine 7 [running]:\nruntime/debug.Stack()\n\t/go/src/runtime/debug/stack.go:26 +0x5e\napp/handlers.Show(0x1)\n\t/srv/app/handlers/show.go:12 +0x1d\nnet/http.HandlerFunc.ServeHTTP(...)\n\t/go/src/net/http/server.go:2220\n"
	frames := parseStack(stack)
	if len(frames) != 3 || frames[1].function != "app/handlers.Show" || frames[1].file != "/srv/app/handlers/show.go" || frames[1].line != 12 {
		t.Fatalf("frames = %+v", frames)
	}
}

func TestVendorCacheKeys(t *testing.T) {
	c := newCore(Config{}, "")
	matches := func(key string) bool {
		for _, m := range c.rejectKeys {
			if m.matches(key) {
				return true
			}
		}

		return false
	}
	if !matches("illuminate:queue:restart") || !matches("telescope:dump") || matches("illuminate:cache:flexible:created:x") || matches("users:1") {
		t.Error("vendor keys don't match as laravel/nightwatch's do")
	}
}
