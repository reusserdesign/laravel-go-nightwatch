# Nightwatch for Laravel for Go

The [Laravel Nightwatch](https://nightwatch.laravel.com) agent client for [Laravel for Go](https://go.laravel.com), after [laravel/nightwatch](https://github.com/laravel/nightwatch): it records requests, queries, cache events, commands, scheduled tasks, job attempts, queued jobs, exceptions, logs, mail, notifications, outgoing requests, and users with the record types and fields laravel/nightwatch sends, and ships them through the same local agent and ingest protocol.

## Install

```shell
go get github.com/reusserdesign/laravel-go-nightwatch
```

In `bootstrap/app.go`, install the package for your user type:

```go
import nightwatch "github.com/reusserdesign/laravel-go-nightwatch"

Packages: []laravel.Package{
	nightwatch.New[models.User](),
},
```

Set `NIGHTWATCH_TOKEN` and run the agent beside the application. The application sends its records to the agent over a local TCP connection or Unix domain socket after each request, command, job attempt, and scheduled task; the agent buffers them and posts them to Nightwatch.

```shell
laravel nightwatch:agent
```

To use a Unix domain socket instead of a port, such as when several applications share a machine, point `NIGHTWATCH_INGEST_URI` at a socket. The application and the agent both read it, so the agent listens where the application sends:

```ini
NIGHTWATCH_INGEST_URI=unix:storage/nightwatch.sock
NIGHTWATCH_INGEST_SOCKET_MODE=660
```

A relative path is found from the application's base path; write an absolute one as `unix:///run/nightwatch/app.sock`. The agent removes a socket left behind by an agent that stopped without cleaning up, refuses to replace anything that isn't a socket or a socket another agent is listening on, and removes its socket when it stops. Socket paths are limited to about 100 bytes.

User records carry the user's `ID`, and its `Name` and `Email` fields as name and username. Change them with `WithUserDetails`, as `Nightwatch::user()` does. A request whose user is only known from its session loads the user with `auth.ModelUsers` (or the `auth.Users` given to `WithUsers`), once every five minutes per user:

```go
nightwatch.New[models.User]().WithUserDetails(func(ctx context.Context, u *models.User) nightwatch.UserDetails {
	return nightwatch.UserDetails{Name: u.DisplayName, Username: u.Handle}
})
```

## Configuration

| Variable | Default | |
| --- | --- | --- |
| `NIGHTWATCH_ENABLED` | `true` | |
| `NIGHTWATCH_TOKEN` | none | The environment's token |
| `NIGHTWATCH_DEPLOY` | `LARAVEL_CLOUD_DEPLOY_UUID`, `FORGE_DEPLOY_COMMIT`, `VAPOR_COMMIT_HASH` | |
| `NIGHTWATCH_SERVER` | the hostname | |
| `NIGHTWATCH_CAPTURE_EXCEPTION_SOURCE_CODE` | `true` | Source lines around frames in the application |
| `NIGHTWATCH_CAPTURE_REQUEST_PAYLOAD` | `false` | Input of requests that fail with a 500 (form and JSON bodies, first 64 KB) |
| `NIGHTWATCH_REDACT_PAYLOAD_FIELDS` | `_token,password,password_confirmation` | |
| `NIGHTWATCH_REDACT_HEADERS` | `Authorization,Cookie,Proxy-Authorization,X-XSRF-TOKEN` | |
| `NIGHTWATCH_REQUEST_SAMPLE_RATE` | `1.0` | |
| `NIGHTWATCH_COMMAND_SAMPLE_RATE` | `1.0` | |
| `NIGHTWATCH_EXCEPTION_SAMPLE_RATE` | `1.0` | Re-samples an unsampled execution that reports an exception |
| `NIGHTWATCH_SCHEDULED_TASK_SAMPLE_RATE` | `1.0` | |
| `NIGHTWATCH_IGNORE_CACHE_EVENTS`, `_MAIL`, `_NOTIFICATIONS`, `_OUTGOING_REQUESTS`, `_QUERIES` | `false` | |
| `NIGHTWATCH_LOG_LEVEL` | `LOG_LEVEL`'s level | Lowest level of log records sent |
| `NIGHTWATCH_INGEST_URI` | `127.0.0.1:2407` | Where the agent listens: a host and port, or a socket as `unix:path` |
| `NIGHTWATCH_INGEST_SOCKET_MODE` | the process's default | The socket file's permissions in octal, such as `660` |
| `NIGHTWATCH_INGEST_TIMEOUT`, `NIGHTWATCH_INGEST_CONNECTION_TIMEOUT` | `0.5` | Seconds |
| `NIGHTWATCH_INGEST_EVENT_BUFFER` | `500` | Records an execution buffers before sending early |
| `NIGHTWATCH_BASE_URL` | `https://nightwatch.laravel.com` | For the agent and `nightwatch:deploy` |
| `NIGHTWATCH_AGENT_LOG_LEVEL` | info | `verbose`, `error`, or `critical` (silent) |

Change anything else in code, such as the reject and redact hooks (`Nightwatch::rejectQueries()`, `redactRequests()`, and the rest):

```go
nightwatch.New[models.User](func(cfg *nightwatch.Config) {
	cfg.Hooks.RejectQueries = append(cfg.Hooks.RejectQueries, func(q *nightwatch.Query) bool {
		return strings.Contains(q.SQL, "telescope_entries")
	})
	cfg.Hooks.RedactRequests = append(cfg.Hooks.RedactRequests, func(r *nightwatch.Request) {
		r.IP = ""
	})
	cfg.Hooks.RejectCacheKeys = append(cfg.Hooks.RejectCacheKeys, `^sessions:`)
	cfg.HandleUnrecoverableErrors = func(err error) { slog.Warn("nightwatch", "error", err) }
})
```

`DefaultVendorCacheKeys` and `DefaultVendorCommands` are dropped unless `Hooks.CaptureDefaultVendorCacheKeys` or `Hooks.CaptureDefaultVendorCommands` is set. `IngestingEvents` is dispatched before records are sent; a listener that returns an error drops them.

### Sampling and context

| PHP | Go |
| --- | --- |
| `Nightwatch::sample($rate)`, `dontSample()`, `sampling()` | `ctx = nightwatch.Sample(ctx, rate)`, `nightwatch.DontSample(ctx)`, `nightwatch.Sampling(ctx)` |
| `Nightwatch::ignore(fn)`, `pause()`, `resume()`, `paused()` | `nightwatch.Ignore(ctx, fn)`, `Pause(ctx)`, `Resume(ctx)`, `Paused(ctx)` |
| `Nightwatch::report($e)` | `nightwatch.Report(ctx, err)` |
| `Sample::rate()`, `always()`, `never()` route middleware | `nightwatch.SampleRate(rate)`, `SampleAlways()`, `SampleNever()` |
| `->before(Sample::rate(0.5))` on a scheduled task | `.Before(nightwatch.SampleTask(0.5))` |

Laravel's hidden context becomes `log.WithHidden`: a request's trace ID (`nightwatch_trace_id`), sampling decision (`nightwatch_should_sample`), and user (`nightwatch_user_id`) travel into the jobs it dispatches, so a job continues the request's trace and is sampled when the request was. The `context` field of each execution record is the request's `log.With` values, as laravel/nightwatch serializes `Context::all()`.

## Commands

| Command | |
| --- | --- |
| `nightwatch:agent` | Runs the agent: `--listen-on`, `--auth-connection-timeout`, `--auth-timeout`, `--ingest-connection-timeout`, `--ingest-timeout`, `--server`, `--silent`, and `-q`/`-v` |
| `nightwatch:status` | Pings the agent; exits 1 when it doesn't answer or Nightwatch is disabled |
| `nightwatch:deploy [deploy]` | Sends a deploy to Nightwatch: `--ref`, `--name`, `--url`, `--timestamp` |

The agent speaks laravel/nightwatch's protocol, over TCP or a Unix domain socket: payloads framed as `<length>:v1:<token hash>:<json>` and answered with `2:OK`, the token hash being the first seven characters of the token's xxh128; `POST /api/agent-auth` with the token for a short-lived ingest token; records posted gzipped as `{"records":[...]}` when the buffer reaches 6 MB or ten seconds after the first record, at most five requests at once; over-quota answers pause ingestion until the next successful authentication. The agent package also runs on its own (`agent.Run`).

## How records are captured

Laravel for Go has no framework events for most of what Nightwatch records, so the package captures them from what the framework does offer:

| Record | Source |
| --- | --- |
| `request`, `user` | Global middleware, plus web and API group middleware for the action stage |
| `query` | Laravel's `query` log line; file and line are the first application frame |
| `cache-event` | Laravel's `cache hit`, `cache missed`, `cache written`, `cache forgotten` lines |
| `outgoing-request` | The HTTP client's request lines |
| `mail` | Laravel's `mail sent` line |
| `command` | Laravel's `command finished` line |
| `log` | Every other line at or above the log level, through `app.LogHandler` |
| `exception` | The report hook, with the location, type, and panic stack from Laravel's error line |
| `job-attempt` | `queue.JobProcessed` |
| `scheduled-task` | `schedule.TaskStarting`, `TaskFinished`, `TaskSkipped`, `TaskFailed` |
| `queued-job` | Only through `nightwatch.QueueDriver`, which wraps a queue connection's driver |
| `notification` | Only through `nightwatch.RecordNotification` |

Laravel writes those lines at the debug level, so the package's log handler reports itself enabled for debug records and passes a record on only when the application's own handlers want it. With OpenTelemetry tracing on, those debug lines then also become span events.

## Differences from laravel/nightwatch

- No `queued-job` or `notification` record without the opt-in helpers above: Laravel for Go dispatches no event when a job is queued or a notification sent.
- Values Go can't provide are sent empty or zero: cache event durations and TTLs, mail subject, recipient and attachment counts, mail duration, outgoing request and response sizes, a query's `connection_type`, `lazy_loads`, `hydrated_models`, `files_read`, `files_written`, and the `bootstrap` and `render` stages. A query's `connection` is the dialect (`sqlite`, `mysql`, `postgres`), a command's `class` is its name, and a scheduled task's timezone is `UTC` (Laravel for Go schedules in UTC) with `without_overlapping`, `run_in_background`, and `even_in_maintenance_mode` false.
- `peak_memory_usage` is the memory the Go process holds, since a Go server has no per-request peak; `php_version` holds the Go version and `laravel_version` the Laravel for Go version.
- An exception's `class` is the Go error's type, its `code` is `0`, and its trace is the panic's stack, the reporting stack for handled reports, or the failure's location alone, since Go errors carry no stack.
- A request's user is known when its work (a query, log, cache read, error) runs with the authenticated context, or else from the session.
- `Sample` returns a context, since Go contexts are immutable: pass it on so the jobs dispatched after follow the new decision.
- The agent doesn't watch a `signature.txt` to restart after deploys, since it's compiled into the binary; a deploy restarts it, and an application sending a new payload version still stops it.
- Livewire, Octane, and Vapor hooks have no counterpart.
- The agent can also listen on a Unix domain socket (`unix:` in `NIGHTWATCH_INGEST_URI`), which laravel/nightwatch's agent can't.

## Testing

`nightwatchtest.NewAgent` fakes the local agent and keeps the records it receives (`NewSocketAgent` listens on a socket instead); `nightwatchtest.NewIngest` fakes Nightwatch's API for the agent and `nightwatch:deploy`:

```go
agent := nightwatchtest.NewAgent(t)
client := laraveltest.New(t, options, laraveltest.Env(agent.Env()))

client.Get("/orders").AssertOK()
request := agent.AssertRecorded(t, "request")
```

Run the package's own tests with:

```shell
go test -race ./...
```

## License

MIT. Ported from [laravel/nightwatch](https://github.com/laravel/nightwatch), MIT, Copyright (c) Taylor Otwell.
