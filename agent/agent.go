// Package agent is the Nightwatch agent: the long-running process that
// nightwatch:agent starts. It listens on NIGHTWATCH_INGEST_URI for the
// records an application sends, authenticates with NIGHTWATCH_TOKEN, and
// posts the records to Nightwatch's ingest, gzipped, as laravel/nightwatch's
// agent does.
//
// The application and the agent share a token hash, so an agent ignores the
// records of an application configured with another token. An application
// sending another payload version stops the agent, so it restarts with the
// new version after a deploy.
package agent

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/reusserdesign/laravel-go-nightwatch/internal/address"
	"github.com/reusserdesign/laravel-go-nightwatch/internal/hashing"
	"github.com/reusserdesign/laravel-go-nightwatch/internal/wire"
)

// Config is the agent's settings.
type Config struct {
	// Token is NIGHTWATCH_TOKEN, the environment's refresh token.
	Token string
	// BaseURL is NIGHTWATCH_BASE_URL, https://nightwatch.laravel.com unless
	// set.
	BaseURL string
	// ListenOn is the address to listen on, NIGHTWATCH_INGEST_URI or
	// 127.0.0.1:2407: a host and port, or a Unix domain socket written as
	// unix:///path/to/nightwatch.sock or unix:relative/path.sock.
	ListenOn string
	// BasePath is where a relative socket path is found, the working
	// directory unless set.
	BasePath string
	// SocketMode, when set, is the permissions of the socket file, such as
	// 0o660 to let only the owner and its group send records.
	SocketMode fs.FileMode
	// Listener, when set, is used instead of listening on ListenOn.
	Listener net.Listener
	// AuthConnectionTimeout and AuthTimeout limit authenticating: 5 and 10
	// seconds unless set.
	AuthConnectionTimeout, AuthTimeout time.Duration
	// IngestConnectionTimeout and IngestTimeout limit posting records: 5
	// and 10 seconds unless set.
	IngestConnectionTimeout, IngestTimeout time.Duration
	// Server names this machine in Nightwatch, the hostname unless set.
	Server string
	// Version goes in the User-Agent header, NightwatchAgent/<version>.
	Version string
	// MaxBufferBytes is how large the buffer grows before it is sent:
	// 6,000,000 bytes unless set.
	MaxBufferBytes int
	// MaxBufferDuration is how long a record waits before the buffer is
	// sent: 10 seconds unless set.
	MaxBufferDuration time.Duration
	// ConcurrentRequestLimit is how many ingest requests may be in flight:
	// 5 unless set.
	ConcurrentRequestLimit int
	// LogLevel is how much the agent writes.
	LogLevel LogLevel
	// Stdout and Stderr receive the agent's lines: information and errors.
	Stdout, Stderr io.Writer
	// Now is the clock, time.Now unless set.
	Now func() time.Time
	// Transport, when set, sends the agent's HTTP requests, such as an
	// httptest server's.
	Transport http.RoundTripper
	// OnListening, when set, is called with the address once the agent is
	// listening.
	OnListening func(addr net.Addr)
}

// ErrPayloadVersionChanged is returned by [Run] when an application sends
// another payload version: the process manager should start the new agent.
var ErrPayloadVersionChanged = errors.New("agent: the incoming payload version has changed")

// Run runs the agent until ctx is done, sending what is buffered before it
// returns. It returns [ErrPayloadVersionChanged] when an application sends
// a payload version the agent doesn't read.
func Run(ctx context.Context, cfg Config) error {
	cfg = withDefaults(cfg)
	log := &logger{out: cfg.Stdout, err: cfg.Stderr, level: cfg.LogLevel, now: cfg.Now}
	userAgent := "NightwatchAgent/" + cfg.Version

	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	auth := &authenticator{
		client: client(cfg.Transport, cfg.AuthConnectionTimeout, cfg.AuthTimeout),
		url:    strings.TrimRight(cfg.BaseURL, "/") + "/api/agent-auth",
		headers: map[string]string{
			"accept":            "application/json",
			"authorization":     "Bearer " + cfg.Token,
			"content-type":      "application/json",
			"nightwatch-server": cfg.Server,
			"user-agent":        userAgent,
		},
		now: cfg.Now,
		log: log,
	}
	in := &ingester{
		client: client(cfg.Transport, cfg.IngestConnectionTimeout, cfg.IngestTimeout),
		headers: map[string]string{
			"accept":            "application/json",
			"content-encoding":  "gzip",
			"content-type":      "application/json",
			"nightwatch-server": cfg.Server,
			"user-agent":        userAgent,
		},
		auth:        auth,
		now:         cfg.Now,
		log:         log,
		maxDuration: cfg.MaxBufferDuration,
		limit:       cfg.ConcurrentRequestLimit,
		ctx:         context.WithoutCancel(ctx),
		buffer:      streamBuffer{threshold: cfg.MaxBufferBytes},
	}
	auth.onUnderQuota = in.resume

	ln := cfg.Listener
	if ln == nil {
		network, addr, err := address.Parse(cfg.ListenOn, cfg.BasePath)
		if err == nil {
			ln, err = address.Listen(network, addr, cfg.SocketMode)
		}
		if err != nil {
			log.error("Server error: " + err.Error())

			return err
		}
	}
	listenOn := cmp.Or(cfg.ListenOn, ln.Addr().String())
	if cfg.Listener != nil || ln.Addr().Network() == "unix" {
		listenOn = ln.Addr().String()
	}
	log.info(fmt.Sprintf("Nightwatch agent initiated: Listening on [%s]; Version [%s]", listenOn, cfg.Version))
	if cfg.OnListening != nil {
		cfg.OnListening(ln.Addr())
	}

	tokenHash := hashing.TokenHash(cfg.Token)
	var conns sync.WaitGroup
	go func() {
		<-ctx.Done()
		ln.Close()
	}()

	auth.hydrate(ctx)

	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() == nil {
				log.error("Server error: " + err.Error())
				cancel(err)
			}

			break
		}
		conns.Add(1)
		go func() {
			defer conns.Done()
			serve(conn, tokenHash, log, in.write, func() {
				log.info("Incoming payload version has changed")
				cancel(ErrPayloadVersionChanged)
			})
		}()
	}

	conns.Wait()
	in.forceDigest()
	auth.stop()
	log.info("Shutting down")

	if cause := context.Cause(ctx); errors.Is(cause, ErrPayloadVersionChanged) {
		return ErrPayloadVersionChanged
	}

	return nil
}

// serve reads one payload from conn, acknowledges it once complete, and
// hands it on, as the agent's Server does.
func serve(conn net.Conn, tokenHash string, log *logger, received func(string), versionChanged func()) {
	var payload wire.Payload
	buf := make([]byte, 64*1024)
	_ = conn.SetDeadline(time.Now().Add(30 * time.Second))
	for !payload.Complete {
		n, err := conn.Read(buf)
		if n > 0 {
			payload.Append(buf[:n])
		}
		if payload.Complete {
			_, _ = conn.Write([]byte(wire.Ack))
		}
		if err != nil {
			if !errors.Is(err, io.EOF) && !payload.Complete {
				log.error("Connection error: " + err.Error())
			}

			break
		}
	}
	conn.Close()

	switch {
	case !payload.Complete:
		length := "0"
		if payload.Length >= 0 {
			length = fmt.Sprint(payload.Length)
		}
		log.error(fmt.Sprintf("Connection error: Incomplete payload received. Length: [%s] Value: [%s]", length, payload.Value))
	case payload.TokenHash != tokenHash:
		log.error("Incoming token hash mismatch! Check your application/agent configuration.")
	case !payload.VersionIsValid():
		versionChanged()
	case payload.Value == wire.Ping:
		log.debug("Ping received")
	default:
		received(payload.Value)
	}
}

func withDefaults(cfg Config) Config {
	cfg.BaseURL = cmp.Or(cfg.BaseURL, "https://nightwatch.laravel.com")
	cfg.ListenOn = cmp.Or(cfg.ListenOn, "127.0.0.1:2407")
	cfg.AuthConnectionTimeout = cmp.Or(cfg.AuthConnectionTimeout, 5*time.Second)
	cfg.AuthTimeout = cmp.Or(cfg.AuthTimeout, 10*time.Second)
	cfg.IngestConnectionTimeout = cmp.Or(cfg.IngestConnectionTimeout, 5*time.Second)
	cfg.IngestTimeout = cmp.Or(cfg.IngestTimeout, 10*time.Second)
	if cfg.Server == "" {
		cfg.Server, _ = os.Hostname()
	}
	cfg.MaxBufferBytes = cmp.Or(cfg.MaxBufferBytes, 6_000_000)
	cfg.MaxBufferDuration = cmp.Or(cfg.MaxBufferDuration, 10*time.Second)
	cfg.ConcurrentRequestLimit = cmp.Or(cfg.ConcurrentRequestLimit, 5)
	if cfg.Now == nil {
		cfg.Now = time.Now
	}

	return cfg
}

// client returns an HTTP client with the connection timeout and the
// overall timeout.
func client(transport http.RoundTripper, connect, timeout time.Duration) *http.Client {
	if transport == nil {
		base := http.DefaultTransport.(*http.Transport).Clone()
		base.DialContext = (&net.Dialer{Timeout: connect}).DialContext
		transport = base
	}

	return &http.Client{Transport: transport, Timeout: timeout}
}
