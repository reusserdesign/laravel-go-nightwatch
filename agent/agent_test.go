package agent_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/reusserdesign/laravel-go-nightwatch/agent"
	"github.com/reusserdesign/laravel-go-nightwatch/internal/hashing"
	"github.com/reusserdesign/laravel-go-nightwatch/internal/wire"
	"github.com/reusserdesign/laravel-go-nightwatch/nightwatchtest"
)

const token = "agent-token"

// lines is a writer that tests may read while the agent writes.
type lines struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *lines) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	return l.buf.Write(p)
}

func (l *lines) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()

	return l.buf.String()
}

type running struct {
	addr   string
	out    *lines
	err    *lines
	cancel context.CancelFunc
	done   chan error
}

func start(t *testing.T, ingest *nightwatchtest.Ingest, change ...func(cfg *agent.Config)) *running {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	r := &running{addr: ln.Addr().String(), out: &lines{}, err: &lines{}, done: make(chan error, 1)}
	cfg := agent.Config{
		Token:             token,
		BaseURL:           ingest.URL + "/",
		Listener:          ln,
		Server:            "web-1",
		Version:           "1.30.7",
		MaxBufferDuration: 50 * time.Millisecond,
		Stdout:            r.out,
		Stderr:            r.err,
	}
	for _, c := range change {
		c(&cfg)
	}
	ctx, cancel := context.WithCancel(context.Background())
	r.cancel = cancel
	go func() { r.done <- agent.Run(ctx, cfg) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-r.done:
		case <-time.After(5 * time.Second):
			t.Error("the agent didn't stop")
		}
	})

	return r
}

// send writes a framed body to the agent and returns its answer.
func send(t *testing.T, addr string, framed []byte) string {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.Write(framed); err != nil {
		t.Fatal(err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	answer, _ := io.ReadAll(conn)

	return string(answer)
}

func eventually(t *testing.T, what string, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !check() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestTheAgentAuthenticatesAndShipsRecordsGzipped(t *testing.T) {
	ingest := nightwatchtest.NewIngest(t)
	a := start(t, ingest)
	hash := hashing.TokenHash(token)

	if got := send(t, a.addr, wire.Frame(hash, `[{"t":"request","v":1}]`)); got != wire.Ack {
		t.Fatalf("answer = %q, want 2:OK", got)
	}
	send(t, a.addr, wire.Frame(hash, `[{"t":"query","v":1},{"t":"log","v":1}]`))

	ingest.WaitFor(t, func() bool { return len(ingest.Records()) == 3 })

	auth := ingest.AuthRequests()[0]
	for header, want := range map[string]string{
		"Authorization":     "Bearer " + token,
		"Accept":            "application/json",
		"Content-Type":      "application/json",
		"Nightwatch-Server": "web-1",
		"User-Agent":        "NightwatchAgent/1.30.7",
	} {
		if got := auth.Header.Get(header); got != want {
			t.Errorf("auth %s = %q, want %q", header, got, want)
		}
	}
	if string(auth.Body) != "{}" {
		t.Errorf("auth body = %s", auth.Body)
	}
	posted := ingest.IngestRequests()
	if len(posted) != 1 {
		t.Fatalf("got %d ingest requests, want the buffer sent once", len(posted))
	}
	if got := string(posted[0].Body); got != `{"records":[{"t":"request","v":1},{"t":"query","v":1},{"t":"log","v":1}]}` {
		t.Errorf("ingest body = %s", got)
	}
	for header, want := range map[string]string{
		"Authorization":    "Bearer " + nightwatchtest.IngestToken,
		"Content-Encoding": "gzip",
		"User-Agent":       "NightwatchAgent/1.30.7",
	} {
		if got := posted[0].Header.Get(header); got != want {
			t.Errorf("ingest %s = %q, want %q", header, got, want)
		}
	}
	eventually(t, "the success line", func() bool { return strings.Contains(a.out.String(), "[INFO] Ingest successful [") })
	if !strings.Contains(a.out.String(), "Nightwatch agent initiated: Listening on ["+a.addr+"]; Version [1.30.7]") {
		t.Errorf("stdout = %s", a.out)
	}
}

func TestAFullBufferIsSentAtOnce(t *testing.T) {
	ingest := nightwatchtest.NewIngest(t)
	a := start(t, ingest, func(cfg *agent.Config) {
		cfg.MaxBufferBytes = 30
		cfg.MaxBufferDuration = time.Hour
	})
	hash := hashing.TokenHash(token)

	send(t, a.addr, wire.Frame(hash, `[{"t":"request","n":1}]`))
	send(t, a.addr, wire.Frame(hash, `[{"t":"request","n":2}]`))

	ingest.WaitFor(t, func() bool { return len(ingest.IngestRequests()) == 1 })
	if got := string(ingest.IngestRequests()[0].Body); got != `{"records":[{"t":"request","n":1}]}` {
		t.Errorf("first body = %s", got)
	}
}

func TestPingsAndForeignTokensAreNotShipped(t *testing.T) {
	ingest := nightwatchtest.NewIngest(t)
	a := start(t, ingest)

	if got := send(t, a.addr, wire.Frame(hashing.TokenHash(token), wire.Ping)); got != wire.Ack {
		t.Fatalf("ping answer = %q", got)
	}
	if got := send(t, a.addr, wire.Frame("0000000", `[{"t":"request"}]`)); got != wire.Ack {
		t.Fatalf("answer = %q", got)
	}

	eventually(t, "the mismatch line", func() bool {
		return strings.Contains(a.err.String(), "[ERROR] Incoming token hash mismatch! Check your application/agent configuration.")
	})
	time.Sleep(100 * time.Millisecond)
	if n := len(ingest.IngestRequests()); n != 0 {
		t.Fatalf("got %d ingest requests, want none", n)
	}
}

func TestAnIncompletePayloadIsReported(t *testing.T) {
	ingest := nightwatchtest.NewIngest(t)
	a := start(t, ingest)

	conn, err := net.Dial("tcp", a.addr)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = conn.Write([]byte("50:v1:abc:[{}"))
	conn.Close()

	eventually(t, "the incomplete line", func() bool {
		return strings.Contains(a.err.String(), "Connection error: Incomplete payload received. Length: [50] Value: [[{}]")
	})
}

func TestANewPayloadVersionStopsTheAgentAfterSendingTheBuffer(t *testing.T) {
	ingest := nightwatchtest.NewIngest(t)
	a := start(t, ingest, func(cfg *agent.Config) { cfg.MaxBufferDuration = time.Hour })
	hash := hashing.TokenHash(token)

	send(t, a.addr, wire.Frame(hash, `[{"t":"request"}]`))
	send(t, a.addr, []byte("15:v2:"+hash+":[{}]"))

	select {
	case err := <-a.done:
		a.done <- err
		if !errors.Is(err, agent.ErrPayloadVersionChanged) {
			t.Fatalf("Run = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the agent kept running")
	}
	if n := len(ingest.Records()); n != 1 {
		t.Fatalf("got %d records, want the buffer sent before stopping", n)
	}
	if out := a.out.String(); !strings.Contains(out, "Incoming payload version has changed") || !strings.Contains(out, "Shutting down") {
		t.Errorf("stdout = %s", out)
	}
}

func TestStoppingSendsTheBuffer(t *testing.T) {
	ingest := nightwatchtest.NewIngest(t)
	a := start(t, ingest, func(cfg *agent.Config) { cfg.MaxBufferDuration = time.Hour })

	send(t, a.addr, wire.Frame(hashing.TokenHash(token), `[{"t":"command"}]`))
	eventually(t, "authentication", func() bool { return len(ingest.AuthRequests()) == 1 })
	a.cancel()

	if err := <-a.done; err != nil {
		t.Fatalf("Run = %v", err)
	}
	a.done <- nil
	if n := len(ingest.Records("command")); n != 1 {
		t.Fatalf("got %d records, want 1", n)
	}
}

func TestOverQuotaPausesUntilAuthenticationSucceedsAgain(t *testing.T) {
	ingest := nightwatchtest.NewIngest(t)
	ingest.AnswerIngest(http.StatusOK, `{"message":"Over quota","stop":true,"refresh_in":0.2}`)
	a := start(t, ingest, func(cfg *agent.Config) { cfg.MaxBufferBytes = 10 })
	hash := hashing.TokenHash(token)

	send(t, a.addr, wire.Frame(hash, `[{"t":"request","n":1}]`))
	eventually(t, "the over quota line", func() bool {
		return strings.Contains(a.err.String(), "[ERROR] Ingest attempted [") && strings.Contains(a.err.String(), "]: 200 [Over quota]")
	})
	ingest.AnswerIngest(http.StatusOK, `{"message":"OK"}`)

	send(t, a.addr, wire.Frame(hash, `[{"t":"request","n":2}]`))
	time.Sleep(50 * time.Millisecond)
	if n := len(ingest.IngestRequests()); n != 1 {
		t.Fatalf("got %d ingest requests while over quota, want 1", n)
	}

	eventually(t, "the second authentication", func() bool { return len(ingest.AuthRequests()) >= 2 })
	eventually(t, "resumed ingestion", func() bool {
		send(t, a.addr, wire.Frame(hash, `[{"t":"request","n":3}]`))

		return len(ingest.Records()) > 0
	})
}

func TestAFailedAuthenticationIsRetriedAndReported(t *testing.T) {
	ingest := nightwatchtest.NewIngest(t)
	ingest.AnswerAuth(http.StatusUnauthorized, `{"message":"Invalid token.","refresh_in":0.1}`)
	a := start(t, ingest, func(cfg *agent.Config) { cfg.MaxBufferBytes = 10 })

	eventually(t, "the failure line", func() bool {
		return strings.Contains(a.err.String(), "]: 401 [Invalid token.]") && strings.Contains(a.err.String(), "[ERROR] Authentication failed [")
	})
	send(t, a.addr, wire.Frame(hashing.TokenHash(token), `[{"t":"request"}]`))
	eventually(t, "the ingest failure", func() bool {
		return strings.Contains(a.err.String(), "Ingest failed [") && strings.Contains(a.err.String(), "No authentication details")
	})
	eventually(t, "a retry", func() bool { return len(ingest.AuthRequests()) >= 2 })
}

func TestAnInvalidAuthenticationAnswerIsAFailure(t *testing.T) {
	ingest := nightwatchtest.NewIngest(t)
	ingest.AnswerAuth(http.StatusOK, `{"token":"x","expires_in":"soon"}`)
	a := start(t, ingest)

	eventually(t, "the failure line", func() bool {
		return strings.Contains(a.err.String(), `Invalid authentication response [{"token":"x","expires_in":"soon"}]`)
	})
}

func TestSilentWritesNothing(t *testing.T) {
	ingest := nightwatchtest.NewIngest(t)
	ingest.AnswerAuth(http.StatusInternalServerError, `oops`)
	a := start(t, ingest, func(cfg *agent.Config) { cfg.LogLevel = agent.LogSilent })

	eventually(t, "authentication", func() bool { return len(ingest.AuthRequests()) == 1 })
	time.Sleep(50 * time.Millisecond)
	if a.out.String()+a.err.String() != "" {
		t.Fatalf("output = %q %q", a.out, a.err)
	}
}

func TestParseLogLevel(t *testing.T) {
	for value, want := range map[string]agent.LogLevel{
		"verbose": agent.LogVerbose, "error": agent.LogError, "critical": agent.LogSilent, "": agent.LogInfo,
	} {
		if got := agent.ParseLogLevel(value); got != want {
			t.Errorf("ParseLogLevel(%q) = %v, want %v", value, got, want)
		}
	}
}

// A relative socket path is found from BasePath, the socket gets
// SocketMode, and it is removed when the agent stops.
func TestTheAgentListensOnARelativeSocket(t *testing.T) {
	base, err := os.MkdirTemp("/tmp", "nw")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(base) })
	path := filepath.Join(base, "nightwatch.sock")

	ingest := nightwatchtest.NewIngest(t)
	out := &lines{}
	listening := make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- agent.Run(ctx, agent.Config{
			Token: token, BaseURL: ingest.URL, ListenOn: "unix:nightwatch.sock", BasePath: base,
			SocketMode: 0o660, Version: "1.30.7", Stdout: out, Stderr: io.Discard,
			OnListening: func(net.Addr) { close(listening) },
		})
	}()
	select {
	case <-listening:
	case err := <-done:
		t.Fatalf("the agent stopped: %v", err)
	}

	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o660 {
		t.Errorf("mode = %v, want 0660", info.Mode().Perm())
	}
	if !strings.Contains(out.String(), "Listening on ["+path+"]") {
		t.Errorf("output = %q", out.String())
	}

	conn, err := net.Dial("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Write(wire.Frame(hashing.TokenHash(token), wire.Ping)); err != nil {
		t.Fatal(err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	answer, _ := io.ReadAll(conn)
	conn.Close()
	if string(answer) != wire.Ack {
		t.Errorf("answer = %q", answer)
	}

	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the socket is left behind: %v", err)
	}
}
