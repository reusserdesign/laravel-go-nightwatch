package agent

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"
)

// ingester buffers the records applications send and posts them to the
// ingest URL gzipped, as the agent's Ingest does: when the buffer would pass
// its size threshold, or ten seconds after the first record, with at most
// five requests in flight.
type ingester struct {
	client      *http.Client
	headers     map[string]string
	auth        *authenticator
	now         func() time.Time
	log         *logger
	maxDuration time.Duration
	limit       int

	mu       sync.Mutex
	ctx      context.Context
	buffer   streamBuffer
	timer    *time.Timer
	inFlight int
	wg       sync.WaitGroup
}

// write adds a payload, a JSON array of records.
func (in *ingester) write(payload string) {
	in.mu.Lock()
	defer in.mu.Unlock()

	if in.buffer.isNotEmpty() && in.buffer.willExceedThresholdWith(payload) {
		in.cancelDelayLocked()
		in.digestLocked()
	}
	in.buffer.write(payload)
	switch {
	case in.buffer.reachedThreshold():
		in.cancelDelayLocked()
		in.digestLocked()
	case in.buffer.isNotEmpty() && in.timer == nil:
		in.timer = time.AfterFunc(in.maxDuration, func() {
			in.mu.Lock()
			defer in.mu.Unlock()
			in.timer = nil
			in.digestLocked()
		})
	}
}

// forceDigest sends what is buffered and waits for every request in flight.
func (in *ingester) forceDigest() {
	in.mu.Lock()
	in.cancelDelayLocked()
	if in.buffer.isNotEmpty() {
		in.digestLocked()
	}
	in.mu.Unlock()
	in.wg.Wait()
}

func (in *ingester) pause() {
	in.mu.Lock()
	defer in.mu.Unlock()
	in.buffer.flush()
	in.buffer.paused = true
}

func (in *ingester) resume() {
	in.mu.Lock()
	defer in.mu.Unlock()
	in.buffer.paused = false
}

func (in *ingester) cancelDelayLocked() {
	if in.timer != nil {
		in.timer.Stop()
		in.timer = nil
	}
}

func (in *ingester) digestLocked() {
	if in.buffer.paused {
		return
	}
	payload := in.buffer.pull()
	if in.inFlight >= in.limit {
		in.log.error(fmt.Sprintf("Ingest failed [0s]: Exceeded concurrent request limit. [%d] requests are processing", in.limit))

		return
	}
	var compressed bytes.Buffer
	zw := gzip.NewWriter(&compressed)
	if _, err := zw.Write(payload); err != nil || zw.Close() != nil {
		in.log.error("Ingest failed [0s]: Unable to compress payload.")

		return
	}

	in.inFlight++
	in.wg.Add(1)
	ctx := in.ctx
	go func() {
		defer func() {
			in.mu.Lock()
			in.inFlight--
			in.mu.Unlock()
			in.wg.Done()
		}()
		in.send(ctx, compressed.Bytes())
	}()
}

// send posts one compressed payload and handles the answer.
func (in *ingester) send(ctx context.Context, body []byte) {
	started := time.Now()
	details := in.auth.get(ctx)
	started = time.Now()
	var (
		status int
		answer []byte
		err    error
	)
	switch {
	case details == nil:
		err = errors.New("No authentication details")
	case in.now().After(details.ExpiresAt):
		err = errors.New("Authentication token expired")
	default:
		headers := make(map[string]string, len(in.headers)+1)
		for name, value := range in.headers {
			headers[name] = value
		}
		headers["authorization"] = "Bearer " + details.Token
		status, answer, err = post(context.WithoutCancel(ctx), in.client, details.IngestURL, headers, body)
	}
	duration := time.Since(started)

	if err == nil {
		p := parseAnswer(status, answer)
		if p.stop {
			in.stop(p, duration, "Ingest attempted")

			return
		}
		in.log.info("Ingest successful [" + seconds(duration) + "]")

		return
	}
	if failed, ok := errors.AsType[*responseError](err); ok {
		p := parseAnswer(failed.status, failed.body)
		if p.stop {
			in.stop(p, duration, "Ingest failed")

			return
		}
		err = errors.New(p.message)
	}
	in.log.error("Ingest failed [" + seconds(duration) + "]: " + err.Error())
}

// stop pauses ingestion until the account is back under its quota.
func (in *ingester) stop(p parsed, duration time.Duration, label string) {
	in.pause()
	in.auth.markOverQuota(p.refreshIn)
	in.log.error(label + " [" + seconds(duration) + "]: " + p.message)
}
