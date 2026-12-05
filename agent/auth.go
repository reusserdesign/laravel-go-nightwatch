package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"
)

// IngestDetails is what POST /api/agent-auth returns for the agent's
// NIGHTWATCH_TOKEN: a short-lived token for the ingest URL.
type IngestDetails struct {
	Token     string
	ExpiresIn int
	IngestURL string
	RefreshIn int
	ExpiresAt time.Time
}

// responseError is an answer with a status of 400 or more, as React's
// ResponseException is.
type responseError struct {
	status int
	body   []byte
}

func (e *responseError) Error() string {
	return fmt.Sprintf("HTTP %d", e.status)
}

// post sends body to url with the client and headers, and returns the body
// of a 2xx answer, or a *responseError.
func post(ctx context.Context, client *http.Client, url string, headers map[string]string, body []byte) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	for name, value := range headers {
		req.Header.Set(name, value)
	}
	res, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer res.Body.Close()
	read, err := io.ReadAll(io.LimitReader(res.Body, 1<<20))
	if err != nil {
		return res.StatusCode, nil, err
	}
	if res.StatusCode >= 400 {
		return res.StatusCode, read, &responseError{status: res.StatusCode, body: read}
	}

	return res.StatusCode, read, nil
}

// parsed is the message, stop flag, and refresh_in of a JSON answer, as the
// agent's parseResponse methods read them.
type parsed struct {
	message   string
	stop      bool
	refreshIn *float64
}

func parseAnswer(status int, body []byte) parsed {
	p := parsed{message: string(body)}
	var answer struct {
		Message   *string  `json:"message"`
		Stop      *bool    `json:"stop"`
		RefreshIn *float64 `json:"refresh_in"`
	}
	if json.Unmarshal(body, &answer) == nil {
		if answer.Message != nil {
			p.message = *answer.Message
		}
		if answer.Stop != nil {
			p.stop = *answer.Stop
		}
		p.refreshIn = answer.RefreshIn
	}
	if len(p.message) > 1005 {
		p.message = p.message[:1000] + "[...]"
	}
	p.message = fmt.Sprintf("%d [%s]", status, p.message)

	return p
}

// authenticator keeps the agent's ingest details fresh, as the agent's
// IngestDetailsRepository does: it authenticates on start, refreshes before
// the details expire, retries failures quickly until the first success and
// slowly after, and backs off while the account is over its quota.
type authenticator struct {
	client  *http.Client
	url     string
	headers map[string]string
	now     func() time.Time
	log     *logger
	// onUnderQuota resumes ingestion once a refresh succeeds after the
	// account went over its quota.
	onUnderQuota func()

	mu               sync.Mutex
	ctx              context.Context
	started          bool
	pending          chan struct{}
	details          *IngestDetails
	overQuota        bool
	hasAuthenticated bool
	failures         int
	timer            *time.Timer
}

// hydrate authenticates in the background.
func (a *authenticator) hydrate(ctx context.Context) {
	a.mu.Lock()
	a.ctx = ctx
	a.mu.Unlock()
	go a.get(ctx)
}

// get returns the current details, authenticating first when there are none
// yet or they expired. It returns nil when authentication failed.
func (a *authenticator) get(ctx context.Context) *IngestDetails {
	a.mu.Lock()
	if !a.started {
		a.started = true
		a.pending = make(chan struct{})
		go a.refreshInto(a.pending, true)
	}
	pending := a.pending
	a.mu.Unlock()

	select {
	case <-pending:
	case <-ctx.Done():
		return nil
	}

	a.mu.Lock()
	details := a.details
	if details != nil && a.now().After(details.ExpiresAt) && a.pending == pending {
		a.pending = make(chan struct{})
		go a.refreshInto(a.pending, true)
	}
	if a.pending != pending {
		pending = a.pending
		a.mu.Unlock()
		select {
		case <-pending:
		case <-ctx.Done():
			return nil
		}
		a.mu.Lock()
		details = a.details
	}
	a.mu.Unlock()

	return details
}

// refreshInto authenticates and closes done. When replace is set, the
// result replaces the details even when it is a failure, as the promise the
// PHP agent hands out does; a scheduled refresh only replaces them on
// success.
func (a *authenticator) refreshInto(done chan struct{}, replace bool) {
	details, stop := a.refresh()
	a.mu.Lock()
	if replace || details != nil {
		a.details = details
	}
	if stop {
		a.details = nil
	}
	a.mu.Unlock()
	close(done)
}

// refresh authenticates once, schedules the next refresh, and reports the
// details, or nil and whether the answer asked the agent to stop.
func (a *authenticator) refresh() (*IngestDetails, bool) {
	a.mu.Lock()
	ctx := a.ctx
	a.mu.Unlock()
	if ctx == nil {
		ctx = context.Background()
	}

	started := time.Now()
	status, body, err := post(context.WithoutCancel(ctx), a.client, a.url, a.headers, []byte("{}"))
	duration := time.Since(started)
	if err == nil {
		var details *IngestDetails
		details, err = a.parseDetails(body)
		if err == nil {
			a.scheduleRefreshIn(float64(details.RefreshIn))
			a.log.info("Authentication successful [" + seconds(duration) + "]")
			a.mu.Lock()
			wasOver := a.overQuota
			a.overQuota = false
			a.hasAuthenticated = true
			a.failures = 0
			a.mu.Unlock()
			if wasOver && a.onUnderQuota != nil {
				a.onUnderQuota()
			}

			return details, false
		}
	}

	a.mu.Lock()
	a.failures++
	a.mu.Unlock()

	message, stop, refreshIn := err.Error(), false, (*float64)(nil)
	if answer, ok := errors.AsType[*responseError](err); ok {
		p := parseAnswer(status, answer.body)
		message, stop, refreshIn = p.message, p.stop, p.refreshIn
	}
	retry := a.retryIn()
	if refreshIn != nil {
		retry = *refreshIn
	}
	a.scheduleRefreshIn(retry)
	a.log.error("Authentication failed [" + seconds(duration) + "]: " + message)

	return nil, stop
}

func (a *authenticator) parseDetails(body []byte) (*IngestDetails, error) {
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	var data map[string]any
	if err := decoder.Decode(&data); err != nil {
		return nil, err
	}
	token, okToken := data["token"].(string)
	ingestURL, okURL := data["ingest_url"].(string)
	expiresIn, okExpires := integer(data["expires_in"])
	refreshIn, okRefresh := integer(data["refresh_in"])
	if !okToken || !okURL || !okExpires || !okRefresh {
		return nil, fmt.Errorf("Invalid authentication response [%s]", body)
	}

	return &IngestDetails{
		Token:     token,
		ExpiresIn: expiresIn,
		IngestURL: ingestURL,
		RefreshIn: refreshIn,
		ExpiresAt: a.now().Add(time.Duration(expiresIn) * time.Second),
	}, nil
}

// integer reads a JSON number that PHP's is_int accepts.
func integer(value any) (int, bool) {
	number, ok := value.(json.Number)
	if !ok {
		return 0, false
	}
	n, err := number.Int64()

	return int(n), err == nil
}

// markOverQuota backs off for refreshIn seconds, or 15 minutes.
func (a *authenticator) markOverQuota(refreshIn *float64) {
	a.mu.Lock()
	a.overQuota = true
	a.mu.Unlock()
	retry := float64(15 * 60)
	if refreshIn != nil {
		retry = *refreshIn
	}
	a.scheduleRefreshIn(retry)
}

// scheduleRefreshIn replaces the scheduled refresh with one in the given
// number of seconds.
func (a *authenticator) scheduleRefreshIn(secs float64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.timer != nil {
		a.timer.Stop()
	}
	a.timer = time.AfterFunc(time.Duration(secs*float64(time.Second)), func() {
		a.mu.Lock()
		a.timer = nil
		ctx := a.ctx
		a.mu.Unlock()
		if ctx != nil && ctx.Err() != nil {
			return
		}
		a.refreshInto(make(chan struct{}), false)
	})
}

// retryIn is how long to wait after a failure: quickly at first until the
// agent has authenticated once, then every five minutes, and hourly in the
// end.
func (a *authenticator) retryIn() float64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.hasAuthenticated {
		if a.failures < 13 {
			return 300
		}

		return 3600
	}
	quick := []float64{2.5, 5, 10, 15, 30, 60, 120, 240}
	if i := a.failures - 1; i < len(quick) {
		return quick[i]
	}
	if a.failures-1 < len(quick)+12 {
		return 300
	}

	return 3600
}

// stop cancels the scheduled refresh.
func (a *authenticator) stop() {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.timer != nil {
		a.timer.Stop()
		a.timer = nil
	}
}
