package nightwatch_test

import (
	"context"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"go.laravel.com/routing"

	"github.com/reusserdesign/laravel-go-nightwatch/agent"
	"github.com/reusserdesign/laravel-go-nightwatch/nightwatchtest"
)

// The application sends its records to a real agent, which ships them to a
// fake Nightwatch.
func TestRecordsTravelThroughTheAgentToNightwatch(t *testing.T) {
	ingest := nightwatchtest.NewIngest(t)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- agent.Run(ctx, agent.Config{
			Token: nightwatchtest.Token, BaseURL: ingest.URL, Listener: ln,
			MaxBufferDuration: 20 * time.Millisecond, Stdout: io.Discard, Stderr: io.Discard,
		})
	}()
	t.Cleanup(func() { cancel(); <-done })

	a := newApp(t, setup{
		env:    map[string]string{"NIGHTWATCH_INGEST_URI": ln.Addr().String()},
		routes: func(route *routing.Router) { route.Get("/", querying) },
	})
	a.Get("/").AssertOK()

	ingest.WaitFor(t, func() bool { return len(ingest.Records("request")) == 1 && len(ingest.Records("query")) == 1 })
	if req := ingest.Records("request")[0]; req.String("server") != "web-1" {
		t.Errorf("request = %v", req)
	}
}

// The application and the agent also talk over a Unix domain socket.
func TestRecordsTravelThroughTheAgentOverASocket(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "nw")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	socket := "unix://" + filepath.Join(dir, "nightwatch.sock")

	ingest := nightwatchtest.NewIngest(t)
	listening := make(chan net.Addr, 1)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- agent.Run(ctx, agent.Config{
			Token: nightwatchtest.Token, BaseURL: ingest.URL, ListenOn: socket, SocketMode: 0o600,
			MaxBufferDuration: 20 * time.Millisecond, Stdout: io.Discard, Stderr: io.Discard,
			OnListening: func(addr net.Addr) { listening <- addr },
		})
	}()
	t.Cleanup(func() { cancel(); <-done })
	select {
	case addr := <-listening:
		if addr.Network() != "unix" {
			t.Fatalf("the agent listens on %s %s", addr.Network(), addr)
		}
	case err := <-done:
		t.Fatalf("the agent stopped: %v", err)
	}

	a := newApp(t, setup{
		env:    map[string]string{"NIGHTWATCH_INGEST_URI": socket},
		routes: func(route *routing.Router) { route.Get("/", querying) },
	})
	a.Get("/").AssertOK()

	ingest.WaitFor(t, func() bool { return len(ingest.Records("request")) == 1 && len(ingest.Records("query")) == 1 })
}
