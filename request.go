package nightwatch

import (
	"context"
	"encoding/json"
	"mime"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.laravel.com/log"
	"go.laravel.com/session"
	"go.laravel.com/web"

	"github.com/reusserdesign/laravel-go-nightwatch/internal/hashing"
)

// requests is the global middleware that begins each request's execution,
// and records the request once its response has been sent.
type requests struct{ core *Core }

// payloadLimit is how much of a request's body is kept for a failure's
// payload.
const payloadLimit = 64 * 1024

func (m requests) Handle(r *web.Request, next web.Next) *web.Response {
	c := m.core
	started := time.Now()
	e := c.newExecution(r, sourceRequest, started, "")
	e.stage, e.stageAt = stageBeforeMiddleware, started
	e.preview = restrict(r.Method+" "+r.URL.Path, tinyText)
	e.sample(c.config.Sampling.Requests)

	id := r.ID()
	c.mu.Lock()
	c.requests[id] = e
	c.mu.Unlock()

	var body []byte
	if c.config.CaptureRequestPayload && supportedContentType(r) {
		body, _ = r.PeekBody(payloadLimit)
	}

	ctx := context.WithValue(r, executionKey{}, e)
	ctx = log.WithHidden(ctx, hiddenTrace, e.trace)
	ctx = log.WithHidden(ctx, hiddenSampling, e.isSampling())
	inner := r.WithContext(ctx)

	res := next(inner)
	e.enter(stageSending, time.Now())
	r.AfterResponse(func() {
		c.finishRequest(inner, e, res, body)

		c.mu.Lock()
		if c.requests[id] == e {
			delete(c.requests, id)
		}
		c.mu.Unlock()
	})

	return res
}

// stages is the web and API group middleware that marks when the route's
// own work starts and ends.
type stages struct{}

func (stages) Handle(r *web.Request, next web.Next) *web.Response {
	e, ok := r.Value(executionKey{}).(*execution)
	if !ok {
		return next(r)
	}
	e.enter(stageAction, time.Now())
	res := next(r)
	e.enter(stageAfterMiddleware, time.Now())

	return res
}

// finishRequest records the request and its user, and sends its records.
func (c *Core) finishRequest(r *web.Request, e *execution, res *web.Response, body []byte) {
	now := time.Now()
	e.enter(stageTerminating, now)
	c.rememberSessionUser(r, e)

	route := r.Route()
	methods := slices.Clone(route.Methods)
	slices.Sort(methods)
	routePath := route.URI
	if routePath != "" && !strings.HasPrefix(routePath, "/") {
		routePath = "/" + routePath
	}
	status := http.StatusInternalServerError
	var size int64
	if res != nil {
		status = res.Status
		if status == 0 {
			status = http.StatusOK
		}
		size = int64(len(res.Body))
		if res.Body == nil {
			size, _ = strconv.ParseInt(res.Header.Get("Content-Length"), 10, 64)
		}
	}
	scheme := "http"
	if r.IsSecure() {
		scheme = "https"
	}
	target := scheme + "://" + r.Host + r.URL.EscapedPath()
	if r.URL.RawQuery != "" {
		target += "?" + r.URL.RawQuery
	}

	headers := r.Header.Clone()
	for _, name := range []string{"Php-Auth-User", "Php-Auth-Pw", "Php-Auth-Digest"} {
		headers.Del(name)
	}
	req := &Request{
		Method:       r.Method,
		URL:          target,
		RouteName:    route.Name,
		RouteMethods: methods,
		RouteDomain:  route.Domain,
		RoutePath:    routePath,
		RouteAction:  route.Handler,
		IP:           r.IP(),
		StatusCode:   status,
		RequestSize:  max(r.ContentLength, 0),
		ResponseSize: size,
		Headers:      headers,
		Payload:      payloadOf(r, body),
	}
	for _, redact := range c.config.Hooks.RedactRequests {
		c.ignoring(e, func() { redact(req) })
	}

	e.enter(stageEnd, time.Now())
	count := e.snapshot()
	count.Context = e.serializedContext(r)
	e.mu.Lock()
	d := e.durations
	duration := d[stageBootstrap] + d[stageBeforeMiddleware] + d[stageAction] + d[stageRender] + d[stageAfterMiddleware] + d[stageSending] + d[stageTerminating]
	userID, user := e.userID, e.user
	started := e.started
	e.mu.Unlock()
	req.Duration = duration

	if userID != "" && user != nil {
		at := time.Now()
		e.write(func() any {
			return userRecord{
				V: 1, T: "user", Timestamp: timestampOf(at),
				ID:       restrict(userID, tinyText),
				Name:     restrict(user.Name, tinyText),
				Username: restrict(user.Username, tinyText),
			}
		})
	}

	headersJSON := c.headersJSON(req.Headers)
	payload := c.serializePayload(r, req)
	group := hashing.XXH128(strings.Join(req.RouteMethods, "|") + "," + req.RouteDomain + "," + req.RoutePath)
	e.write(func() any {
		return requestRecord{
			V: 1, T: "request", Timestamp: timestampOf(started),
			Deploy: c.deploy, Server: c.server,
			Group:        group,
			TraceID:      e.trace,
			User:         userID,
			Method:       req.Method,
			URL:          req.URL,
			RouteName:    req.RouteName,
			RouteMethods: nonNil(req.RouteMethods),
			RouteDomain:  req.RouteDomain,
			RoutePath:    req.RoutePath,
			RouteAction:  req.RouteAction,
			IP:           req.IP,
			Duration:     micros(req.Duration),
			StatusCode:   req.StatusCode,
			RequestSize:  req.RequestSize,
			ResponseSize: req.ResponseSize,
			Bootstrap:    micros(d[stageBootstrap]),
			BeforeMiddle: micros(d[stageBeforeMiddleware]),
			Action:       micros(d[stageAction]),
			Render:       micros(d[stageRender]),
			AfterMiddle:  micros(d[stageAfterMiddleware]),
			Sending:      micros(d[stageSending]),
			Terminating:  micros(d[stageTerminating]),
			counters:     count,
			Headers:      headersJSON,
			Payload:      payload,
		}
	})
	e.finish()
}

func nonNil(values []string) []string {
	if values == nil {
		return []string{}
	}

	return values
}

// headersJSON encodes the headers with lowercase names, redacting those
// that RedactHeaders names, as RedactsHeaders does.
func (c *Core) headersJSON(headers http.Header) string {
	all := make(map[string][]string, len(headers))
	for name, values := range headers {
		all[strings.ToLower(name)] = slices.Clone(values)
	}
	for _, name := range c.config.RedactHeaders {
		key := strings.ToLower(name)
		values, ok := all[key]
		if !ok {
			continue
		}
		for i, value := range values {
			switch key {
			case "authorization", "proxy-authorization":
				values[i] = redactAuthorization(value)
			case "cookie":
				values[i] = redactCookie(value)
			default:
				values[i] = redacted(value)
			}
		}
	}
	encoded, err := encode(all)
	if err != nil {
		return `{"_nightwatch_error":"Failed to serialize headers"}`
	}

	return restrict(encoded, text)
}

func redacted(value string) string {
	return "[" + strconv.Itoa(len(value)) + " bytes redacted]"
}

// authorizationSchemes are the schemes whose name is kept when an
// Authorization header is redacted.
var authorizationSchemes = []string{
	"basic", "bearer", "concealed", "digest", "dpop", "gnap", "hoba", "mutual", "negotiate",
	"oauth", "privatetoken", "scram-sha-1", "scram-sha-256", "vapid",
}

func redactAuthorization(value string) string {
	scheme, rest, ok := strings.Cut(value, " ")
	if !ok || !slices.Contains(authorizationSchemes, strings.ToLower(scheme)) {
		return redacted(value)
	}

	return scheme + " " + redacted(rest)
}

func redactCookie(value string) string {
	cookies := strings.Split(value, ";")
	out := make([]string, 0, len(cookies))
	for _, cookie := range cookies {
		name, val, ok := strings.Cut(cookie, "=")
		if !ok {
			return redacted(value)
		}
		out = append(out, strings.TrimSpace(name)+"="+redacted(val))
	}

	return strings.Join(out, "; ")
}

// supportedContentType reports whether the request's input can be kept.
func supportedContentType(r *web.Request) bool {
	mediaType, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))

	return mediaType == "application/x-www-form-urlencoded" || mediaType == "multipart/form-data" ||
		mediaType == "application/json" || strings.HasSuffix(mediaType, "+json")
}

// payloadOf reads the request's input from the body peeked at its start.
func payloadOf(r *web.Request, body []byte) map[string]any {
	payload := map[string]any{}
	if len(body) == 0 {
		return payload
	}
	mediaType, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
	switch {
	case mediaType == "application/x-www-form-urlencoded":
		values, err := url.ParseQuery(string(body))
		if err != nil {
			return payload
		}
		for key, value := range values {
			if len(value) == 1 {
				payload[key] = value[0]
			} else {
				payload[key] = value
			}
		}
	case mediaType == "application/json" || strings.HasSuffix(mediaType, "+json"):
		_ = json.Unmarshal(body, &payload)
	}

	return payload
}

// serializePayload returns the input of a request that failed with a 500,
// as RequestSensor does.
func (c *Core) serializePayload(r *web.Request, req *Request) string {
	if req.StatusCode != http.StatusInternalServerError {
		return ""
	}
	if slices.Contains([]string{"GET", "HEAD", "OPTIONS", "TRACE"}, r.Method) && len(req.Payload) == 0 {
		return ""
	}
	if !c.config.CaptureRequestPayload {
		return `{"_nightwatch_error":"NOT_ENABLED"}`
	}
	if !supportedContentType(r) && len(req.Payload) == 0 {
		return `{"_nightwatch_error":"UNSUPPORTED_CONTENT_TYPE"}`
	}
	payload := c.redactPayload(req.Payload)
	payload["_nightwatch_files"] = []any{}
	encoded, err := encode(payload)
	if err != nil {
		return `{"_nightwatch_error":"SERIALIZATION_FAILED"}`
	}

	return restrict(encoded, text)
}

// redactPayload replaces the string values of RedactPayloadFields, at any
// depth, with their length.
func (c *Core) redactPayload(values map[string]any) map[string]any {
	out := make(map[string]any, len(values))
	for key, value := range values {
		switch v := value.(type) {
		case map[string]any:
			out[key] = c.redactPayload(v)
		case string:
			if slices.Contains(c.config.RedactPayloadFields, key) {
				out[key] = redacted(v)
			} else {
				out[key] = v
			}
		default:
			out[key] = v
		}
	}

	return out
}

// rememberSessionUser reads the signed-in user from the request's session
// when no work in the request saw the user.
func (c *Core) rememberSessionUser(r *web.Request, e *execution) {
	e.mu.Lock()
	known := e.userID != "" && e.user != nil
	e.mu.Unlock()
	if known || !r.HasSession() {
		return
	}
	id, ok := r.Session().Value[string](session.UserIDKey)
	if !ok || id == "" {
		return
	}
	details := c.users(context.WithValue(context.WithoutCancel(r), ignoredKey{}, true), id)
	e.mu.Lock()
	if e.userID == "" {
		e.userID = restrict(id, tinyText)
	}
	if e.user == nil {
		e.user = details
	}
	e.mu.Unlock()
}

// rememberUser remembers the authenticated user that ctx carries.
func (c *Core) rememberUser(ctx context.Context, e *execution) {
	e.mu.Lock()
	known := e.user != nil
	e.mu.Unlock()
	if known {
		return
	}
	id, details := c.user(ctx)
	if id == "" {
		return
	}
	e.mu.Lock()
	e.userID = restrict(id, tinyText)
	e.user = details
	e.mu.Unlock()
}
