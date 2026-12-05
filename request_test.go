package nightwatch_test

import (
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"go.laravel.com/cache"
	"go.laravel.com/db"
	"go.laravel.com/httpclient"
	"go.laravel.com/routing"
	"go.laravel.com/web"

	"github.com/reusserdesign/laravel-go-nightwatch/nightwatchtest"
)

func TestARequestIsRecordedWithItsRoute(t *testing.T) {
	a := newApp(t, setup{routes: func(route *routing.Router) {
		route.Get("/users/{user}", func(r *web.Request) *web.Response {
			return web.Text("hello")
		}).Name("users.show")
	}})

	a.Get("/users/7?tab=posts").AssertOK()

	req := a.agent.AssertRecorded(t, "request")
	for key, want := range map[string]string{
		"method":       "GET",
		"route_name":   "users.show",
		"route_path":   "/users/{user}",
		"status_code":  "200",
		"server":       "web-1",
		"deploy":       "v1.2.3",
		"v":            "1",
		"route_domain": "",
	} {
		if got := req.String(key); got != want {
			t.Errorf("%s = %q, want %q", key, got, want)
		}
	}
	if url := req.String("url"); !strings.HasSuffix(url, "/users/7?tab=posts") {
		t.Errorf("url = %q", url)
	}
	if req.Number("response_size") != 5 {
		t.Errorf("response_size = %v", req["response_size"])
	}
	if methods, _ := req["route_methods"].([]any); len(methods) != 2 || methods[0] != "GET" || methods[1] != "HEAD" {
		t.Errorf("route_methods = %v", req["route_methods"])
	}
	if req.String("trace_id") == "" || req.String("_group") == "" || req.Number("timestamp") == 0 {
		t.Errorf("record = %v", req)
	}
	if !strings.Contains(req.String("route_action"), "TestARequestIsRecordedWithItsRoute") {
		t.Errorf("route_action = %q", req.String("route_action"))
	}
	if payloads := a.agent.Payloads(); payloads[0].TokenHash != nightwatchtest.TokenHash(nightwatchtest.Token) || payloads[0].Version != "v1" {
		t.Errorf("payload = %+v", payloads[0])
	}
}

func TestTheWorkOfARequestIsRecordedWithIt(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(upstream.Close)

	var logger *slog.Logger
	a := newApp(t, setup{routes: func(route *routing.Router) {
		route.Get("/work", func(r *web.Request) *web.Response {
			if _, err := db.Select[int](r, "select 1 where 1 in (1, 2, 3)"); err != nil {
				return web.Fail(err)
			}
			if err := cache.Put(r, "greeting", "hi", time.Minute); err != nil {
				return web.Fail(err)
			}
			if _, _, err := cache.Get[string](r, "greeting"); err != nil {
				return web.Fail(err)
			}
			if _, _, err := cache.Get[string](r, "missing"); err != nil {
				return web.Fail(err)
			}
			if _, err := httpclient.Get(r, upstream.URL+"/rates?key=secret"); err != nil {
				return web.Fail(err)
			}
			logger.WarnContext(r, "Something odd.", "order", 42)

			return web.Text("done")
		})
	}})

	logger = a.log()
	a.Get("/work").AssertOK()
	records := a.agent.Wait(t, 1, "request")
	req := records[0]

	query := a.agent.AssertRecorded(t, "query")
	if query.String("sql") != "select 1 where 1 in (1, 2, 3)" || query.String("connection") != "sqlite" {
		t.Errorf("query = %v", query)
	}
	if !strings.HasSuffix(query.String("file"), "request_test.go") || query.Number("line") == 0 {
		t.Errorf("query location = %s:%v", query.String("file"), query["line"])
	}
	if query.String("execution_source") != "request" || query.String("execution_id") != req.String("trace_id") ||
		query.String("trace_id") != req.String("trace_id") || query.String("execution_stage") != "action" ||
		query.String("execution_preview") != "GET /work" {
		t.Errorf("query execution = %v", query)
	}

	var kinds []string
	for _, e := range a.agent.Records("cache-event") {
		kinds = append(kinds, e.String("type")+" "+e.String("key"))
	}
	if strings.Join(kinds, ",") != "write greeting,hit greeting,miss missing" {
		t.Errorf("cache events = %v", kinds)
	}

	out := a.agent.AssertRecorded(t, "outgoing-request")
	if out.String("method") != "GET" || out.String("status_code") != "202" || !strings.HasPrefix(out.String("host"), "127.0.0.1") ||
		!strings.Contains(out.String("url"), "/rates") {
		t.Errorf("outgoing request = %v", out)
	}

	logged := a.agent.Records("log")
	if len(logged) != 1 || logged[0].String("level") != "warning" || logged[0].String("message") != "Something odd." ||
		logged[0].String("context") != `{"order":42}` {
		t.Errorf("logs = %v", logged)
	}

	for key, want := range map[string]float64{"queries": 1, "cache_events": 3, "outgoing_requests": 1, "logs": 1, "exceptions": 0} {
		if got := req.Number(key); got != want {
			t.Errorf("request %s = %v, want %v", key, got, want)
		}
	}
	if req.Number("action") <= 0 || req.Number("duration") <= 0 {
		t.Errorf("request timings = %v", req)
	}
}

func TestAFailingRequestRecordsItsException(t *testing.T) {
	a := newApp(t, setup{routes: func(route *routing.Router) {
		route.Post("/orders", func(r *web.Request) *web.Response {
			return web.Fail(errors.New("the payment gateway timed out"))
		})
	}})

	a.Post("/orders", url.Values{"item": {"mug"}}).AssertStatus(http.StatusInternalServerError)

	ex := a.agent.AssertRecorded(t, "exception")
	if ex.String("message") != "the payment gateway timed out" || ex["handled"] != false || ex.String("v") != "3" {
		t.Errorf("exception = %v", ex)
	}
	if ex.String("class") != "*errors.errorString" {
		t.Errorf("class = %q", ex.String("class"))
	}
	if !strings.HasSuffix(ex.String("file"), "request_test.go") || ex.Number("line") == 0 {
		t.Errorf("location = %s:%v", ex.String("file"), ex["line"])
	}
	if !strings.Contains(ex.String("trace"), "request_test.go:") {
		t.Errorf("trace = %s", ex.String("trace"))
	}
	req := a.agent.AssertRecorded(t, "request")
	if req.Number("exceptions") != 1 || req.String("exception_preview") != "the payment gateway timed out" || req.String("status_code") != "500" {
		t.Errorf("request = %v", req)
	}
	if req.String("payload") != `{"_nightwatch_error":"NOT_ENABLED"}` {
		t.Errorf("payload = %s", req.String("payload"))
	}
}

func TestARequestThatReportsAnErrorRecordsItHandled(t *testing.T) {
	a := newApp(t, setup{routes: func(route *routing.Router) {
		route.Get("/report", func(r *web.Request) *web.Response {
			r.Report(errors.New("cache warmup failed"))

			return web.Text("ok")
		})
	}})

	a.Get("/report").AssertOK()

	ex := a.agent.AssertRecorded(t, "exception")
	if ex["handled"] != true || ex.String("message") != "cache warmup failed" {
		t.Errorf("exception = %v", ex)
	}
	if !strings.HasSuffix(ex.String("file"), "request_test.go") {
		t.Errorf("file = %q", ex.String("file"))
	}
	if req := a.agent.AssertRecorded(t, "request"); req.String("exception_preview") != "" || req.Number("exceptions") != 1 {
		t.Errorf("request = %v", req)
	}
}
