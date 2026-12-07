// Package nightwatchtest fakes both ends of Nightwatch for tests: [Agent]
// stands in for the local agent an application sends its records to, and
// [Ingest] stands in for Nightwatch's API that the agent authenticates with
// and posts records to. Neither talks to the network beyond the loopback
// interface.
//
// Point an application at the fake agent with its environment:
//
//	agent := nightwatchtest.NewAgent(t)
//	client := laraveltest.New(t, options, laraveltest.Env(agent.Env()))
//	client.Get("/").AssertOK()
//	agent.AssertRecorded(t, "request")
package nightwatchtest

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/reusserdesign/laravel-go-nightwatch/internal/hashing"
	"github.com/reusserdesign/laravel-go-nightwatch/internal/wire"
)

// Token is the NIGHTWATCH_TOKEN that [Agent.Env] sets.
const Token = "nightwatch-test-token"

// Record is one record as the application serialized it.
type Record map[string]any

// Type returns the record's t field, such as request or query.
func (r Record) Type() string {
	t, _ := r["t"].(string)

	return t
}

// String returns the named field as text.
func (r Record) String(key string) string {
	switch value := r[key].(type) {
	case string:
		return value
	case nil:
		return ""
	default:
		return fmt.Sprint(value)
	}
}

// Number returns the named field as a number.
func (r Record) Number(key string) float64 {
	n, _ := r[key].(float64)

	return n
}

// Payload is one framed payload the fake agent received.
type Payload struct {
	Version   string
	TokenHash string
	Body      string
}

// Agent is a fake local Nightwatch agent. It acknowledges every complete
// payload, as the real agent does, and keeps the records.
type Agent struct {
	ln net.Listener

	mu       sync.Mutex
	payloads []Payload
	records  []Record
	changed  chan struct{}
}

// NewAgent starts a fake agent on a free loopback port. It stops when the
// test ends.
func NewAgent(t testing.TB) *Agent {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("nightwatchtest: listen: %v", err)
	}
	a := &Agent{ln: ln, changed: make(chan struct{})}
	go a.accept()
	t.Cleanup(func() { ln.Close() })

	return a
}

// NewSocketAgent starts a fake agent on a Unix domain socket in a new
// temporary directory, for testing an application configured with a
// unix: NIGHTWATCH_INGEST_URI. It stops when the test ends.
func NewSocketAgent(t testing.TB) *Agent {
	t.Helper()
	// Socket paths are limited to about 100 bytes, so keep the directory
	// short rather than using t.TempDir.
	dir, err := os.MkdirTemp("", "nw")
	if err != nil {
		t.Fatalf("nightwatchtest: %v", err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	ln, err := net.Listen("unix", filepath.Join(dir, "nightwatch.sock"))
	if err != nil {
		t.Fatalf("nightwatchtest: listen: %v", err)
	}
	a := &Agent{ln: ln, changed: make(chan struct{})}
	go a.accept()
	t.Cleanup(func() { ln.Close() })

	return a
}

// Address returns the value to set as NIGHTWATCH_INGEST_URI: the host and
// port, or unix:// and the socket's path.
func (a *Agent) Address() string {
	if a.ln.Addr().Network() == "unix" {
		return "unix://" + a.ln.Addr().String()
	}

	return a.ln.Addr().String()
}

// Env returns NIGHTWATCH_TOKEN and NIGHTWATCH_INGEST_URI for the fake agent,
// for laraveltest.Env.
func (a *Agent) Env() map[string]string {
	return map[string]string{
		"NIGHTWATCH_TOKEN":      Token,
		"NIGHTWATCH_INGEST_URI": a.Address(),
	}
}

func (a *Agent) accept() {
	for {
		conn, err := a.ln.Accept()
		if err != nil {
			return
		}
		go a.serve(conn)
	}
}

func (a *Agent) serve(conn net.Conn) {
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	var payload wire.Payload
	buf := make([]byte, 32*1024)
	for !payload.Complete {
		n, err := conn.Read(buf)
		if n > 0 {
			payload.Append(buf[:n])
		}
		if err != nil && !payload.Complete {
			return
		}
	}
	_, _ = conn.Write([]byte(wire.Ack))

	a.mu.Lock()
	defer a.mu.Unlock()
	a.payloads = append(a.payloads, Payload{Version: payload.Version, TokenHash: payload.TokenHash, Body: payload.Value})
	if payload.Value != wire.Ping {
		var records []Record
		if json.Unmarshal([]byte(payload.Value), &records) == nil {
			a.records = append(a.records, records...)
		}
	}
	close(a.changed)
	a.changed = make(chan struct{})
}

// Payloads returns every payload received, PINGs included.
func (a *Agent) Payloads() []Payload {
	a.mu.Lock()
	defer a.mu.Unlock()

	return slices.Clone(a.payloads)
}

// Records returns every record received, of the given types or of any.
func (a *Agent) Records(types ...string) []Record {
	a.mu.Lock()
	defer a.mu.Unlock()

	return filter(a.records, types)
}

// Wait waits up to five seconds for n records of the given types, or of
// any, and returns them. It fails the test when they don't arrive.
func (a *Agent) Wait(t testing.TB, n int, types ...string) []Record {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		a.mu.Lock()
		records, changed := filter(a.records, types), a.changed
		a.mu.Unlock()
		if len(records) >= n {
			return records
		}
		select {
		case <-changed:
		case <-deadline:
			t.Fatalf("nightwatchtest: got %d records of types %v, want %d: %v", len(records), types, n, a.Records())

			return nil
		}
	}
}

// AssertRecorded fails the test unless a record of type t arrived, and
// returns the first.
func (a *Agent) AssertRecorded(tb testing.TB, t string) Record {
	tb.Helper()

	return a.Wait(tb, 1, t)[0]
}

// AssertNothingRecorded fails the test if any record of the given types,
// or of any type, arrived.
func (a *Agent) AssertNothingRecorded(t testing.TB, types ...string) {
	t.Helper()
	if records := a.Records(types...); len(records) > 0 {
		t.Fatalf("nightwatchtest: got %d records, want none: %v", len(records), records)
	}
}

func filter(records []Record, types []string) []Record {
	var found []Record
	for _, r := range records {
		if len(types) == 0 || slices.Contains(types, r.Type()) {
			found = append(found, r)
		}
	}

	return found
}

// IngestRequest is one request the fake Nightwatch API received, with its
// body decompressed.
type IngestRequest struct {
	Path   string
	Header http.Header
	Body   []byte
}

// Ingest is a fake Nightwatch API: POST /api/agent-auth, POST /api/ingest,
// and POST /api/deployments. Its auth endpoint answers a token that lasts an
// hour unless told otherwise.
type Ingest struct {
	*httptest.Server

	mu           sync.Mutex
	auth         []IngestRequest
	ingests      []IngestRequest
	deployments  []IngestRequest
	records      []Record
	authAnswer   answer
	ingestAnswer answer
	changed      chan struct{}
}

type answer struct {
	status int
	body   string
}

// IngestToken is the token the fake auth endpoint hands out.
const IngestToken = "ingest-token"

// NewIngest starts a fake Nightwatch API. It stops when the test ends.
func NewIngest(t testing.TB) *Ingest {
	t.Helper()
	in := &Ingest{changed: make(chan struct{})}
	in.Server = httptest.NewServer(http.HandlerFunc(in.serve))
	in.authAnswer = answer{status: http.StatusOK, body: fmt.Sprintf(
		`{"token":%q,"expires_in":3600,"refresh_in":3000,"ingest_url":%q}`, IngestToken, in.Server.URL+"/api/ingest",
	)}
	in.ingestAnswer = answer{status: http.StatusOK, body: `{"message":"OK"}`}
	t.Cleanup(in.Close)

	return in
}

// AnswerAuth makes the auth endpoint answer with status and body.
func (in *Ingest) AnswerAuth(status int, body string) {
	in.mu.Lock()
	defer in.mu.Unlock()
	in.authAnswer = answer{status: status, body: body}
}

// AnswerIngest makes the ingest endpoint answer with status and body, such
// as {"message":"Over quota","stop":true,"refresh_in":60}.
func (in *Ingest) AnswerIngest(status int, body string) {
	in.mu.Lock()
	defer in.mu.Unlock()
	in.ingestAnswer = answer{status: status, body: body}
}

func (in *Ingest) serve(w http.ResponseWriter, r *http.Request) {
	body, err := read(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)

		return
	}
	req := IngestRequest{Path: r.URL.Path, Header: r.Header.Clone(), Body: body}

	in.mu.Lock()
	var reply answer
	switch {
	case r.Method == http.MethodPost && r.URL.Path == "/api/agent-auth":
		in.auth = append(in.auth, req)
		reply = in.authAnswer
	case r.Method == http.MethodPost && r.URL.Path == "/api/ingest":
		in.ingests = append(in.ingests, req)
		reply = in.ingestAnswer
		if r.Header.Get("Authorization") != "Bearer "+IngestToken {
			reply = answer{status: http.StatusUnauthorized, body: `{"message":"Unauthenticated."}`}
		} else if reply.status < 300 {
			var batch struct {
				Records []Record `json:"records"`
			}
			if json.Unmarshal(body, &batch) == nil {
				in.records = append(in.records, batch.Records...)
			}
		}
	case r.Method == http.MethodPost && r.URL.Path == "/api/deployments":
		in.deployments = append(in.deployments, req)
		reply = answer{status: http.StatusOK, body: `{}`}
	default:
		reply = answer{status: http.StatusNotFound, body: `{"message":"Not found."}`}
	}
	close(in.changed)
	in.changed = make(chan struct{})
	in.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(reply.status)
	_, _ = io.WriteString(w, reply.body)
}

func read(r *http.Request) ([]byte, error) {
	var body io.Reader = r.Body
	if r.Header.Get("Content-Encoding") == "gzip" {
		zr, err := gzip.NewReader(r.Body)
		if err != nil {
			return nil, err
		}
		defer zr.Close()
		body = zr
	}
	data, err := io.ReadAll(body)
	if err != nil {
		return nil, err
	}
	if r.Header.Get("Content-Encoding") == "gzip" && len(data) == 0 {
		return nil, errors.New("empty gzip body")
	}

	return bytes.Clone(data), nil
}

// AuthRequests returns the agent's authentication requests.
func (in *Ingest) AuthRequests() []IngestRequest {
	in.mu.Lock()
	defer in.mu.Unlock()

	return slices.Clone(in.auth)
}

// IngestRequests returns the agent's ingest requests.
func (in *Ingest) IngestRequests() []IngestRequest {
	in.mu.Lock()
	defer in.mu.Unlock()

	return slices.Clone(in.ingests)
}

// Deployments returns the requests nightwatch:deploy sent.
func (in *Ingest) Deployments() []IngestRequest {
	in.mu.Lock()
	defer in.mu.Unlock()

	return slices.Clone(in.deployments)
}

// Records returns the records ingested, of the given types or of any.
func (in *Ingest) Records(types ...string) []Record {
	in.mu.Lock()
	defer in.mu.Unlock()

	return filter(in.records, types)
}

// WaitFor waits up to five seconds until done reports true, checking after
// each request. It fails the test otherwise.
func (in *Ingest) WaitFor(t testing.TB, done func() bool) {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		in.mu.Lock()
		changed := in.changed
		in.mu.Unlock()
		if done() {
			return
		}
		select {
		case <-changed:
		case <-deadline:
			t.Fatal("nightwatchtest: timed out waiting for the fake Nightwatch API")

			return
		}
	}
}

// TokenHash returns the token hash an application configured with token
// sends, for checking payloads.
func TokenHash(token string) string {
	return hashing.TokenHash(token)
}
