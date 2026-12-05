package nightwatch

import (
	"context"
	"time"

	"go.laravel.com/queue"
	"go.laravel.com/schedule"

	"github.com/reusserdesign/laravel-go-nightwatch/internal/hashing"
)

// jobProcessed records a job attempt once the worker finishes it, and
// sends the attempt's records, as JobAttemptSensor does.
func (c *Core) jobProcessed(ctx context.Context, ev queue.JobProcessed) error {
	if ev.Job.Connection == "sync" {
		return nil
	}
	id := string(ev.Job.ID)
	c.mu.Lock()
	e, ok := c.jobs[id]
	if !ok {
		e = c.startJobLocked(ctx, id, ev.Job.Name)
	}
	delete(c.jobs, id)
	c.mu.Unlock()
	c.rememberUser(ctx, e)

	status := "processed"
	switch ev.Outcome {
	case queue.Released, queue.Retrying:
		status = "released"
	case queue.Failed:
		status = "failed"
	}
	started := time.Now().Add(-ev.Duration)
	e.mu.Lock()
	e.started = started
	e.mu.Unlock()
	count := e.snapshot()
	count.Context = e.serializedContext(ctx)
	e.write(func() any {
		e.mu.Lock()
		user, attemptID := e.userID, e.id
		e.mu.Unlock()

		return jobAttemptRecord{
			V: 1, T: "job-attempt", Timestamp: timestampOf(started),
			Deploy: c.deploy, Server: c.server,
			Group:      hashing.XXH128(ev.Job.Name),
			TraceID:    e.trace,
			User:       user,
			JobID:      id,
			AttemptID:  attemptID,
			Attempt:    ev.Job.Attempt,
			Name:       ev.Job.Name,
			Connection: ev.Job.Connection,
			Queue:      ev.Job.Queue,
			Status:     status,
			Duration:   micros(ev.Duration),
			counters:   count,
		}
	})
	e.finish()

	return nil
}

// taskStarting begins a scheduled task's execution, with a trace of its
// own, as prepareForScheduledTask does.
func (c *Core) taskStarting(ctx context.Context, ev schedule.TaskStarting) error {
	c.mu.Lock()
	c.startTaskLocked(ctx, ev.Task.Name)
	c.mu.Unlock()

	return nil
}

// taskFinished records a scheduled task that ran.
func (c *Core) taskFinished(ctx context.Context, ev schedule.TaskFinished) error {
	status := "processed"
	if ev.Result.Err != nil {
		status = "failed"
	}
	c.recordTask(ctx, ev.Result.Task, status, ev.Result.Duration)

	return nil
}

// taskSkipped records a scheduled task that didn't run.
func (c *Core) taskSkipped(ctx context.Context, ev schedule.TaskSkipped) error {
	c.mu.Lock()
	c.startTaskLocked(ctx, ev.Task.Name)
	c.mu.Unlock()
	c.recordTask(ctx, ev.Task, "skipped", 0)

	return nil
}

// taskFailed records a scheduled task whose check, lock, or hook failed
// before it ran. A task that ran and failed was recorded when it finished.
func (c *Core) taskFailed(ctx context.Context, ev schedule.TaskFailed) error {
	name := ev.Result.Task.Name
	c.mu.Lock()
	finished := c.finishedTasks[name]
	delete(c.finishedTasks, name)
	c.mu.Unlock()
	if finished {
		return nil
	}
	c.recordTask(ctx, ev.Result.Task, "failed", ev.Result.Duration)

	return nil
}

// recordTask writes a scheduled task record and sends the task's records,
// as ScheduledTaskSensor does.
func (c *Core) recordTask(ctx context.Context, task schedule.TaskInfo, status string, duration time.Duration) {
	c.mu.Lock()
	e, ok := c.tasks[task.Name]
	if !ok {
		e = c.startTaskLocked(ctx, task.Name)
	}
	delete(c.tasks, task.Name)
	c.finishedTasks[task.Name] = true
	c.mu.Unlock()

	repeat := int(task.Repeat / time.Second)
	group := hashing.XXH128(task.Name + "," + task.Expression + ",UTC")
	if repeat > 0 {
		group = hashing.XXH128(task.Name + "," + task.Expression + ",UTC," + itoa(repeat))
	}
	e.mu.Lock()
	started := e.started
	e.mu.Unlock()
	count := e.snapshot()
	count.Context = e.serializedContext(ctx)
	e.write(func() any {
		return scheduledTaskRecord{
			V: 1, T: "scheduled-task", Timestamp: timestampOf(started),
			Deploy: c.deploy, Server: c.server,
			Group:         group,
			TraceID:       e.trace,
			Name:          task.Name,
			Cron:          task.Expression,
			Timezone:      "UTC",
			RepeatSeconds: repeat,
			OnOneServer:   task.OnOneRunner,
			Status:        status,
			Duration:      micros(duration),
			counters:      count,
		}
	})
	e.finish()
}
