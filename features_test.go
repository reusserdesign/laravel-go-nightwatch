package nightwatch_test

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/cache"
	"go.laravel.com/console"
	"go.laravel.com/db"
	"go.laravel.com/event"
	"go.laravel.com/laraveltest"
	"go.laravel.com/mail"
	"go.laravel.com/queue"
	"go.laravel.com/routing"
	"go.laravel.com/schedule"
	"go.laravel.com/web"

	nightwatch "github.com/reusserdesign/laravel-go-nightwatch"
	"github.com/reusserdesign/laravel-go-nightwatch/nightwatchtest"
)

func ok(r *web.Request) *web.Response { return web.Text("ok") }

func querying(r *web.Request) *web.Response {
	if _, err := db.Select[int](r, "select 1"); err != nil {
		return web.Fail(err)
	}

	return web.Text("ok")
}

func TestAnUnsampledRequestSendsNothing(t *testing.T) {
	a := newApp(t, setup{
		env:    map[string]string{"NIGHTWATCH_REQUEST_SAMPLE_RATE": "0"},
		routes: func(route *routing.Router) { route.Get("/", querying) },
	})

	a.Get("/").AssertOK()
	a.Get("/").AssertOK()

	time.Sleep(50 * time.Millisecond)
	a.agent.AssertNothingRecorded(t)
}

func TestAnExceptionSamplesAnUnsampledRequestAtTheExceptionRate(t *testing.T) {
	a := newApp(t, setup{
		env: map[string]string{"NIGHTWATCH_REQUEST_SAMPLE_RATE": "0", "NIGHTWATCH_EXCEPTION_SAMPLE_RATE": "1"},
		routes: func(route *routing.Router) {
			route.Get("/", func(r *web.Request) *web.Response {
				_, _ = db.Select[int](r, "select 1")

				return web.Fail(errors.New("boom"))
			})
		},
	})

	a.Get("/").AssertStatus(http.StatusInternalServerError)

	a.agent.AssertRecorded(t, "exception")
	a.agent.AssertRecorded(t, "request")
	a.agent.AssertRecorded(t, "query")
}

func TestRouteMiddlewareSetsTheSampleRate(t *testing.T) {
	a := newApp(t, setup{routes: func(route *routing.Router) {
		route.Middleware(nightwatch.SampleNever()).Get("/never", querying)
		route.Get("/always", querying)
	}})

	a.Get("/never").AssertOK()
	a.Get("/always").AssertOK()

	requests := a.agent.Wait(t, 1, "request")
	time.Sleep(50 * time.Millisecond)
	if requests = a.agent.Records("request"); len(requests) != 1 || !strings.HasSuffix(requests[0].String("url"), "/always") {
		t.Fatalf("requests = %v", requests)
	}
}

func TestIgnoreAndPauseKeepWorkOut(t *testing.T) {
	a := newApp(t, setup{routes: func(route *routing.Router) {
		route.Get("/", func(r *web.Request) *web.Response {
			_ = nightwatch.Ignore(r, func(ctx context.Context) error {
				if !nightwatch.Paused(ctx) {
					t.Error("Paused is false inside Ignore")
				}
				_, err := db.Select[string](ctx, "select 'ignored'")

				return err
			})
			nightwatch.Pause(r)
			_, _ = db.Select[string](r, "select 'paused'")
			nightwatch.Resume(r)
			_, _ = db.Select[string](r, "select 'kept'")

			return web.Text("ok")
		})
	}})

	a.Get("/").AssertOK()

	a.agent.Wait(t, 1, "request")
	queries := a.agent.Records("query")
	if len(queries) != 1 || queries[0].String("sql") != "select 'kept'" {
		t.Fatalf("queries = %v", queries)
	}
}

func TestHooksRejectAndRedact(t *testing.T) {
	a := newApp(t, setup{
		configure: []func(cfg *nightwatch.Config){func(cfg *nightwatch.Config) {
			cfg.Hooks.RejectQueries = append(cfg.Hooks.RejectQueries, func(q *nightwatch.Query) bool {
				return strings.Contains(q.SQL, "secret")
			})
			cfg.Hooks.RedactQueries = append(cfg.Hooks.RedactQueries, func(q *nightwatch.Query) {
				q.SQL = strings.ToUpper(q.SQL)
			})
			cfg.Hooks.RedactRequests = append(cfg.Hooks.RedactRequests, func(r *nightwatch.Request) {
				r.IP = ""
				r.URL = "redacted"
			})
			cfg.Hooks.RejectCacheKeys = append(cfg.Hooks.RejectCacheKeys, `^sessions:`)
		}},
		routes: func(route *routing.Router) {
			route.Get("/", func(r *web.Request) *web.Response {
				_, _ = db.Select[string](r, "select 'secret'")
				_, _ = db.Select[string](r, "select 'public'")
				_ = cache.Put(r, "sessions:1", "x", time.Minute)
				_ = cache.Put(r, "illuminate:foundation", "x", time.Minute)
				_ = cache.Put(r, "kept", "x", time.Minute)

				return web.Text("ok")
			})
		},
	})

	a.Get("/").AssertOK()

	req := a.agent.AssertRecorded(t, "request")
	if req.String("ip") != "" || req.String("url") != "redacted" {
		t.Errorf("request = %v", req)
	}
	if queries := a.agent.Records("query"); len(queries) != 1 || queries[0].String("sql") != "SELECT 'PUBLIC'" {
		t.Errorf("queries = %v", queries)
	}
	if events := a.agent.Records("cache-event"); len(events) != 1 || events[0].String("key") != "kept" {
		t.Errorf("cache events = %v", events)
	}
}

func TestHeadersAreRedacted(t *testing.T) {
	a := newApp(t, setup{routes: func(route *routing.Router) { route.Get("/", ok) }})

	a.WithHeader("Authorization", "Bearer abc123").WithHeader("X-Trace", "kept").WithCookie("theme", "dark").Get("/").AssertOK()

	headers := a.agent.AssertRecorded(t, "request").String("headers")
	for _, want := range []string{`"authorization":["Bearer [6 bytes redacted]"]`, `"x-trace":["kept"]`, `"cookie":["theme=[4 bytes redacted]"]`} {
		if !strings.Contains(headers, want) {
			t.Errorf("headers = %s, want %s", headers, want)
		}
	}
}

func TestTheInputOfAFailedRequestIsCapturedWhenEnabled(t *testing.T) {
	a := newApp(t, setup{
		env: map[string]string{"NIGHTWATCH_CAPTURE_REQUEST_PAYLOAD": "true"},
		routes: func(route *routing.Router) {
			route.Post("/login", func(r *web.Request) *web.Response { return web.Fail(errors.New("down")) })
		},
	})

	a.Post("/login", url.Values{"email": {"taylor@example.com"}, "password": {"secret"}}).AssertStatus(http.StatusInternalServerError)

	payload := a.agent.AssertRecorded(t, "request").String("payload")
	if !strings.Contains(payload, `"password":"[6 bytes redacted]"`) || !strings.Contains(payload, `"email":"taylor@example.com"`) {
		t.Errorf("payload = %s", payload)
	}
}

func TestTheAuthenticatedUserIsRecorded(t *testing.T) {
	a := newApp(t, setup{routes: func(route *routing.Router) { route.Get("/", querying) }})

	a.ActingAs(&User{ID: 42, Name: "Taylor", Email: "taylor@example.com"}).Get("/").AssertOK()

	user := a.agent.AssertRecorded(t, "user")
	if user.String("id") != "42" || user.String("name") != "Taylor" || user.String("username") != "taylor@example.com" {
		t.Errorf("user = %v", user)
	}
	if req := a.agent.AssertRecorded(t, "request"); req.String("user") != "42" {
		t.Errorf("request user = %q", req.String("user"))
	}
	if q := a.agent.AssertRecorded(t, "query"); q.String("user") != "42" {
		t.Errorf("query user = %q", q.String("user"))
	}
}

func TestUserDetailsMayBeCustomized(t *testing.T) {
	pkg := nightwatch.New[User]().WithUserDetails(func(_ context.Context, u *User) nightwatch.UserDetails {
		return nightwatch.UserDetails{Name: "Agent " + u.Name, Username: "@" + u.Name}
	})
	a := newApp(t, setup{package_: pkg, routes: func(route *routing.Router) { route.Get("/", querying) }})

	a.ActingAs(&User{ID: 1, Name: "smith"}).Get("/").AssertOK()

	if user := a.agent.AssertRecorded(t, "user"); user.String("name") != "Agent smith" || user.String("username") != "@smith" {
		t.Errorf("user = %v", user)
	}
}

type welcome struct{}

func (welcome) Build() mail.Message {
	return mail.Message{To: []mail.Address{mail.Addr("taylor@example.com")}, Subject: "Welcome", HTML: "<p>Hi</p>"}
}

func TestMailIsRecorded(t *testing.T) {
	a := newApp(t, setup{routes: func(route *routing.Router) {
		route.Get("/", func(r *web.Request) *web.Response {
			if err := mail.Send(r, welcome{}); err != nil {
				return web.Fail(err)
			}

			return web.Text("ok")
		})
	}})

	a.Get("/").AssertOK()

	m := a.agent.AssertRecorded(t, "mail")
	if m.String("mailer") == "" || !strings.HasSuffix(m.String("class"), "welcome") {
		t.Errorf("mail = %v", m)
	}
	if req := a.agent.AssertRecorded(t, "request"); req.Number("mail") != 1 {
		t.Errorf("request mail = %v", req["mail"])
	}
}

type invoicePaid struct{}

func TestNotificationsAreRecordedWhereTheyAreSent(t *testing.T) {
	a := newApp(t, setup{routes: func(route *routing.Router) {
		route.Get("/", func(r *web.Request) *web.Response {
			nightwatch.RecordNotification(r, "mail", invoicePaid{}, 3*time.Millisecond)

			return web.Text("ok")
		})
	}})

	a.Get("/").AssertOK()

	n := a.agent.AssertRecorded(t, "notification")
	if n.String("channel") != "mail" || n.String("class") != "github.com/reusserdesign/laravel-go-nightwatch_test.invoicePaid" || n.Number("duration") != 3000 {
		t.Errorf("notification = %v", n)
	}
}

// Ship is a job.
type Ship struct{ Order int }

func (Ship) Handle(ctx context.Context) error {
	_, err := db.Select[string](ctx, "select 'shipping'")

	return err
}

func TestQueuedJobsAreRecordedThroughTheWrappedDriver(t *testing.T) {
	a := newApp(t, setup{
		env: map[string]string{"QUEUE_CONNECTION": "recorded"},
		change: func(options *laravel.Options) {
			options.Jobs = []any{Ship{}}
			options.QueueConnections = map[string]queue.Connection{
				"recorded": {Driver: nightwatch.QueueDriver("recorded", queue.DiscardDriver), Queue: "orders"},
			}
		},
		routes: func(route *routing.Router) {
			route.Get("/", func(r *web.Request) *web.Response {
				if _, err := queue.Dispatch(r, Ship{Order: 1}); err != nil {
					return web.Fail(err)
				}

				return web.Text("ok")
			})
		},
	})

	a.Get("/").AssertOK()

	job := a.agent.AssertRecorded(t, "queued-job")
	if job.String("connection") != "recorded" || job.String("queue") != "orders" ||
		!strings.HasSuffix(job.String("name"), ".Ship") || job.String("job_id") == "" {
		t.Errorf("queued job = %v", job)
	}
	if req := a.agent.AssertRecorded(t, "request"); req.Number("jobs_queued") != 1 {
		t.Errorf("jobs_queued = %v", req["jobs_queued"])
	}
}

// recordID is a job that remembers the ID of its attempt.
type recordID struct{}

var attemptIDs sync.Map

func (recordID) Handle(ctx context.Context) error {
	attemptIDs.Store("last", string(queue.AttemptOf(ctx).ID()))
	_, err := db.Select[string](ctx, "select 'in a job'")

	return err
}

func TestAJobAttemptIsRecordedWithItsWork(t *testing.T) {
	a := newApp(t, setup{change: func(options *laravel.Options) { options.Jobs = []any{recordID{}} }})

	if err := queue.From(a.Context()).DispatchSync(a.Context(), recordID{}); err != nil {
		t.Fatal(err)
	}
	id, _ := attemptIDs.Load("last")
	err := event.Dispatch(a.Context(), queue.JobProcessed{
		Job:      queue.JobInfo{ID: queue.JobID(id.(string)), Name: "app/jobs.RecordID", Connection: "redis", Queue: "default", Attempt: 2},
		Outcome:  queue.Retrying,
		Duration: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	attempt := a.agent.AssertRecorded(t, "job-attempt")
	for key, want := range map[string]string{
		"job_id": id.(string), "name": "app/jobs.RecordID", "connection": "redis", "queue": "default",
		"attempt": "2", "status": "released", "duration": "20000", "queries": "1",
	} {
		if got := attempt.String(key); got != want {
			t.Errorf("%s = %q, want %q", key, got, want)
		}
	}
	q := a.agent.AssertRecorded(t, "query")
	if q.String("execution_source") != "job" || q.String("execution_id") != attempt.String("attempt_id") || q.String("execution_preview") == "" {
		t.Errorf("query = %v", q)
	}
}

func TestSyncJobsAreNotAttempts(t *testing.T) {
	a := newApp(t, setup{})

	_ = event.Dispatch(a.Context(), queue.JobProcessed{Job: queue.JobInfo{ID: "1", Connection: "sync"}})

	time.Sleep(50 * time.Millisecond)
	a.agent.AssertNothingRecorded(t, "job-attempt")
}

func TestScheduledTasksAreRecorded(t *testing.T) {
	a := newApp(t, setup{})
	task := schedule.TaskInfo{Name: "reports:generate", Expression: "0 6 * * *", OnOneRunner: true, Repeat: 30 * time.Second}

	ctx := a.Context()
	_ = event.Dispatch(ctx, schedule.TaskStarting{Task: task})
	_ = event.Dispatch(ctx, schedule.TaskFinished{Result: schedule.Result{Task: task, Err: errors.New("failed"), Duration: time.Second}})
	_ = event.Dispatch(ctx, schedule.TaskFailed{Result: schedule.Result{Task: task, Err: errors.New("failed")}})
	_ = event.Dispatch(ctx, schedule.TaskSkipped{Task: schedule.TaskInfo{Name: "emails:send", Expression: "* * * * *"}})

	tasks := a.agent.Wait(t, 2, "scheduled-task")
	time.Sleep(50 * time.Millisecond)
	if tasks = a.agent.Records("scheduled-task"); len(tasks) != 2 {
		t.Fatalf("tasks = %v", tasks)
	}
	ran, skipped := tasks[0], tasks[1]
	for key, want := range map[string]string{
		"name": "reports:generate", "cron": "0 6 * * *", "timezone": "UTC", "status": "failed",
		"duration": "1e+06", "on_one_server": "true", "repeat_seconds": "30",
	} {
		if got := ran.String(key); got != want {
			t.Errorf("%s = %q, want %q", key, got, want)
		}
	}
	if skipped.String("status") != "skipped" || skipped.Number("duration") != 0 {
		t.Errorf("skipped = %v", skipped)
	}
}

// Rebuild is a command that queries.
type Rebuild struct{}

func (Rebuild) Name() string        { return "search:rebuild" }
func (Rebuild) Description() string { return "Rebuild the index" }
func (Rebuild) Run(ctx context.Context, c *console.Console) error {
	_, err := db.Select[string](ctx, "select 'rebuilding'")
	if err != nil {
		return err
	}

	return console.Exit(3)
}

func TestACommandIsRecordedWithItsWork(t *testing.T) {
	a := newApp(t, setup{change: func(options *laravel.Options) { options.Commands = []laravel.Command{Rebuild{}} }})

	a.Command("search:rebuild").AssertExitCode(3)

	cmd := a.agent.AssertRecorded(t, "command")
	if cmd.String("name") != "search:rebuild" || cmd.String("exit_code") != "3" || cmd.Number("queries") != 1 {
		t.Errorf("command = %v", cmd)
	}
	q := a.agent.AssertRecorded(t, "query")
	if q.String("execution_source") != "command" || q.String("trace_id") != cmd.String("trace_id") || q.String("execution_preview") != "search:rebuild" {
		t.Errorf("query = %v", q)
	}
}

func TestStatusPingsTheAgent(t *testing.T) {
	a := newApp(t, setup{})

	a.Command("nightwatch:status").AssertSuccessful().AssertErrorOutputContains("The Nightwatch agent is running and accepting connections")

	payloads := a.agent.Payloads()
	if len(payloads) != 1 || payloads[0].Body != "PING" {
		t.Fatalf("payloads = %v", payloads)
	}
	a.agent.AssertNothingRecorded(t, "command")
}

func TestStatusPingsAnAgentOnASocket(t *testing.T) {
	agent := nightwatchtest.NewSocketAgent(t)
	a := newApp(t, setup{env: agent.Env()})

	a.Command("nightwatch:status").AssertSuccessful().AssertErrorOutputContains("The Nightwatch agent is running and accepting connections")
	if payloads := agent.Payloads(); len(payloads) != 1 || payloads[0].Body != "PING" {
		t.Fatalf("payloads = %v", payloads)
	}
}

func TestStatusFailsWithoutAnAgent(t *testing.T) {
	a := newApp(t, setup{env: map[string]string{"NIGHTWATCH_INGEST_URI": "127.0.0.1:1"}})

	a.Command("nightwatch:status").AssertExitCode(1).AssertErrorOutputContains("Failed connecting to the agent")
}

func TestStatusWhenDisabled(t *testing.T) {
	a := newApp(t, setup{env: map[string]string{"NIGHTWATCH_ENABLED": "false"}, routes: func(route *routing.Router) { route.Get("/", querying) }})

	a.Command("nightwatch:status").AssertExitCode(1).AssertErrorOutputContains("Nightwatch is disabled")
	a.Get("/").AssertOK()
	time.Sleep(50 * time.Millisecond)
	a.agent.AssertNothingRecorded(t)
}

func TestDeploySendsTheDeployToNightwatch(t *testing.T) {
	ingest := nightwatchtest.NewIngest(t)
	a := newApp(t, setup{env: map[string]string{"NIGHTWATCH_BASE_URL": ingest.URL}})

	a.Command("nightwatch:deploy v2 --ref=abc123 --name=Release --timestamp=2026-12-04T10:00:00Z").
		AssertSuccessful().AssertErrorOutputContains("Deployment sent to Nightwatch successfully.")

	sent := ingest.Deployments()
	if len(sent) != 1 || sent[0].Header.Get("Authorization") != "Bearer "+nightwatchtest.Token {
		t.Fatalf("deployments = %v", sent)
	}
	body := string(sent[0].Body)
	for _, want := range []string{`"deploy":"v2"`, `"ref":"abc123"`, `"name":"Release"`, `"url":null`, `"timestamp":"2026-12-04 10:00:00.000000"`} {
		if !strings.Contains(body, want) {
			t.Errorf("body = %s, want %s", body, want)
		}
	}
}

func TestDeployNeedsADeploy(t *testing.T) {
	a := newApp(t, setup{env: map[string]string{"NIGHTWATCH_DEPLOY": ""}})

	a.Command("nightwatch:deploy").AssertErrorOutputContains("Please configure the [NIGHTWATCH_DEPLOY] environment variable.")
}

func TestIngestingListenersMayDropRecords(t *testing.T) {
	a := newApp(t, setup{
		change: func(options *laravel.Options) {
			options.Listeners = []laravel.Listener{laravel.ListenAtDispatch(func(_ context.Context, e nightwatch.IngestingEvents) error {
				if e.EventCount() > 0 {
					return errors.New("not today")
				}

				return nil
			})}
		},
		routes: func(route *routing.Router) { route.Get("/", querying) },
	})

	a.Get("/").AssertOK()
	time.Sleep(50 * time.Millisecond)
	a.agent.AssertNothingRecorded(t)
}

func TestUnrecoverableErrorsReachTheirHandler(t *testing.T) {
	errs := make(chan error, 4)
	a := newApp(t, setup{
		env: map[string]string{"NIGHTWATCH_INGEST_URI": "127.0.0.1:1"},
		configure: []func(cfg *nightwatch.Config){func(cfg *nightwatch.Config) {
			cfg.HandleUnrecoverableErrors = func(err error) { errs <- err }
		}},
		routes: func(route *routing.Router) { route.Get("/", ok) },
	})

	a.Get("/").AssertOK()

	select {
	case err := <-errs:
		if !strings.Contains(err.Error(), "Failed connecting to the agent") {
			t.Errorf("err = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no error")
	}
}

func TestReportRecordsAHandledException(t *testing.T) {
	a := newApp(t, setup{routes: func(route *routing.Router) {
		route.Get("/", func(r *web.Request) *web.Response {
			nightwatch.Report(r, errors.New("noted"))

			return web.Text("ok")
		})
	}})

	a.Get("/").AssertOK()

	if ex := a.agent.AssertRecorded(t, "exception"); ex["handled"] != true || ex.String("message") != "noted" {
		t.Errorf("exception = %v", ex)
	}
}

func TestSamplingIsReadable(t *testing.T) {
	var before, after bool
	a := newApp(t, setup{routes: func(route *routing.Router) {
		route.Get("/", func(r *web.Request) *web.Response {
			before = nightwatch.Sampling(r)
			ctx := nightwatch.DontSample(r)
			after = nightwatch.Sampling(ctx)

			return web.Text("ok")
		})
	}})

	a.Get("/").AssertOK()
	if !before || after {
		t.Fatalf("Sampling = %v then %v", before, after)
	}
}

var _ = laraveltest.Env
