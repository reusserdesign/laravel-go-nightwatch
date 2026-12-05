package nightwatch

import (
	"cmp"
	"context"
	"encoding/json"
	"time"

	"go.laravel.com/queue"

	"github.com/reusserdesign/laravel-go-nightwatch/internal/hashing"
)

// QueueDriver wraps a queue connection's driver so each job pushed through
// it is recorded as a queued job, as Nightwatch records Laravel's
// JobQueued events. Laravel for Go has no event for a dispatched job, so
// wrap the drivers of the connections whose jobs you want to see:
//
//	QueueConnections: map[string]queue.Connection{
//		"redis": {Driver: nightwatch.QueueDriver("redis", redisqueue.New(client))},
//	},
//
// The wrapper keeps the driver's bulk pushes and queue sizes.
func QueueDriver(connection string, driver queue.Driver) queue.Driver {
	d := queueDriver{Driver: driver, connection: connection}
	bulk, isBulk := driver.(queue.BulkPusher)
	sizer, isSizer := driver.(queue.Sizer)
	switch {
	case isBulk && isSizer:
		return struct {
			queueDriver
			queue.Sizer
			bulkPusher
		}{d, sizer, bulkPusher{d, bulk}}
	case isBulk:
		return struct {
			queueDriver
			bulkPusher
		}{d, bulkPusher{d, bulk}}
	case isSizer:
		return struct {
			queueDriver
			queue.Sizer
		}{d, sizer}
	default:
		return d
	}
}

type queueDriver struct {
	queue.Driver
	connection string
}

func (d queueDriver) Push(ctx context.Context, name string, payload []byte, delay time.Duration) error {
	started := time.Now()
	if err := d.Driver.Push(ctx, name, payload, delay); err != nil {
		return err
	}
	queued(ctx, d.connection, name, payload, started)

	return nil
}

type bulkPusher struct {
	d    queueDriver
	bulk queue.BulkPusher
}

func (b bulkPusher) PushBulk(ctx context.Context, name string, payloads [][]byte) error {
	started := time.Now()
	if err := b.bulk.PushBulk(ctx, name, payloads); err != nil {
		return err
	}
	for _, payload := range payloads {
		queued(ctx, b.d.connection, name, payload, started)
	}

	return nil
}

// queued records a job pushed to the queue.
func queued(ctx context.Context, connection, queueName string, payload []byte, started time.Time) {
	c := lookup(ctx)
	if c == nil || !c.config.Enabled || ctx.Value(ignoredKey{}) != nil {
		return
	}
	e := c.executionOf(ctx)
	if e == nil {
		return
	}
	e.mu.Lock()
	paused := e.paused
	e.mu.Unlock()
	if paused {
		return
	}
	var stored struct {
		ID  string `json:"id"`
		Job string `json:"job"`
	}
	_ = json.Unmarshal(payload, &stored)
	job := &QueuedJob{
		JobID:      stored.ID,
		Name:       stored.Job,
		Connection: connection,
		Queue:      cmp.Or(queueName, "default"),
		Duration:   time.Since(started),
	}
	for _, reject := range c.config.Hooks.RejectQueuedJobs {
		rejected := false
		c.ignoring(e, func() { rejected = reject(job) })
		if rejected {
			return
		}
	}

	at, stage := time.Now(), e.currentStage()
	e.mu.Lock()
	e.count.JobsQueued++
	e.mu.Unlock()
	group := hashing.XXH128(job.Name)
	e.write(func() any {
		return queuedJobRecord{
			V: 1, T: "queued-job", Timestamp: timestampOf(at),
			executionFields: e.fields(group, stage),
			JobID:           job.JobID,
			Name:            restrict(job.Name, text),
			Connection:      restrict(job.Connection, tinyText),
			Queue:           restrict(job.Queue, tinyText),
			Duration:        micros(job.Duration),
		}
	})
}
