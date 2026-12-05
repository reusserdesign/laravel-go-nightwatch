package nightwatch

import (
	"context"
	"reflect"
	"strconv"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/log"
	"go.laravel.com/web"

	"github.com/reusserdesign/laravel-go-nightwatch/internal/hashing"
)

// From returns the Nightwatch service that ctx's application installed. It
// panics when the application didn't install the package.
func From(ctx context.Context) *Core {
	if c := lookup(ctx); c != nil {
		return c
	}

	return laravel.ServicesOf[*Core](ctx)
}

// Sample decides, with probability rate, whether the records of the
// request, command, job, or scheduled task that ctx belongs to are sent,
// as Nightwatch::sample does. It returns ctx carrying the decision, so the
// jobs it dispatches follow it:
//
//	ctx = nightwatch.Sample(r, 0.1)
func Sample(ctx context.Context, rate float64) context.Context {
	c := lookup(ctx)
	if c == nil {
		return ctx
	}
	e := c.executionOf(ctx)
	if e == nil {
		return ctx
	}

	return log.WithHidden(ctx, hiddenSampling, e.sample(rate))
}

// DontSample drops the records of the work ctx belongs to, as
// Nightwatch::dontSample does.
func DontSample(ctx context.Context) context.Context {
	return Sample(ctx, 0)
}

// Sampling reports whether the records of the work ctx belongs to are
// sent.
func Sampling(ctx context.Context) bool {
	c := lookup(ctx)
	if c == nil {
		return false
	}
	e := c.executionOf(ctx)

	return e != nil && e.isSampling()
}

// Ignore runs work without recording anything it does, as
// Nightwatch::ignore does. The jobs it dispatches aren't sampled.
func Ignore(ctx context.Context, work func(ctx context.Context) error) error {
	ctx = context.WithValue(ctx, ignoredKey{}, true)

	return work(log.WithHidden(ctx, hiddenSampling, false))
}

// Pause stops recording the work ctx belongs to until [Resume], as
// Nightwatch::pause does.
func Pause(ctx context.Context) {
	setPaused(ctx, true)
}

// Resume records the work ctx belongs to again after [Pause].
func Resume(ctx context.Context) {
	setPaused(ctx, false)
}

// Paused reports whether recording the work ctx belongs to is paused.
func Paused(ctx context.Context) bool {
	if ctx != nil && ctx.Value(ignoredKey{}) != nil {
		return true
	}
	c := lookup(ctx)
	if c == nil {
		return false
	}
	e := c.executionOf(ctx)
	if e == nil {
		return false
	}
	e.mu.Lock()
	defer e.mu.Unlock()

	return e.paused
}

func setPaused(ctx context.Context, paused bool) {
	c := lookup(ctx)
	if c == nil {
		return
	}
	if e := c.executionOf(ctx); e != nil {
		e.mu.Lock()
		e.paused = paused
		e.mu.Unlock()
	}
}

// Report records err as a handled exception of the work ctx belongs to,
// without logging it, as Nightwatch::report does. Use laravel.Report to
// log and report it as well.
func Report(ctx context.Context, err error) {
	c := lookup(ctx)
	if c == nil || err == nil || !c.config.Enabled || Paused(ctx) {
		return
	}
	if e := c.executionOf(ctx); e != nil {
		c.recordException(e, err, true, 2)
	}
}

// RecordNotification records a notification sent on channel, which took
// duration. Laravel for Go has no event for a sent notification, so call it
// where the application sends them:
//
//	started := time.Now()
//	err := notification.Send(ctx, user, InvoicePaid{Invoice: invoice})
//	nightwatch.RecordNotification(ctx, "mail", InvoicePaid{}, time.Since(started))
func RecordNotification(ctx context.Context, channel string, notification any, duration time.Duration) {
	c := lookup(ctx)
	if c == nil || !c.config.Enabled || c.config.Filtering.IgnoreNotifications || Paused(ctx) {
		return
	}
	e := c.executionOf(ctx)
	if e == nil {
		return
	}
	n := &Notification{Channel: channel, Class: typeName(notification), Duration: duration}
	for _, reject := range c.config.Hooks.RejectNotifications {
		rejected := false
		c.ignoring(e, func() { rejected = reject(n) })
		if rejected {
			return
		}
	}

	at, stage := time.Now().Add(-duration), e.currentStage()
	e.mu.Lock()
	e.count.Notifications++
	e.mu.Unlock()
	group := hashing.XXH128(n.Class)
	e.write(func() any {
		return notificationRecord{
			V: 1, T: "notification", Timestamp: timestampOf(at),
			executionFields: e.fields(group, stage),
			Channel:         restrict(n.Channel, tinyText),
			Class:           restrict(n.Class, tinyText),
			Duration:        micros(n.Duration),
		}
	})
}

// typeName names value's type with its package path, as Laravel for Go
// names jobs: app/notifications.InvoicePaid.
func typeName(value any) string {
	if s, ok := value.(string); ok {
		return s
	}
	t := reflect.TypeOf(value)
	if t == nil {
		return ""
	}
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t.PkgPath() == "" || t.Name() == "" {
		return t.String()
	}

	return t.PkgPath() + "." + t.Name()
}

// SampleRate is route middleware that samples the route's requests at
// rate instead of NIGHTWATCH_REQUEST_SAMPLE_RATE, as Sample::rate does:
//
//	route.Middleware(nightwatch.SampleRate(0.1)).Get("/health/deep", health.Deep)
func SampleRate(rate float64) web.Middleware {
	return sampleRate{rate: rate}
}

// SampleAlways is route middleware that sends every request's records.
func SampleAlways() web.Middleware { return SampleRate(1) }

// SampleNever is route middleware that drops every request's records.
func SampleNever() web.Middleware { return SampleRate(0) }

type sampleRate struct{ rate float64 }

func (s sampleRate) Handle(r *web.Request, next web.Next) *web.Response {
	return next(r.WithContext(Sample(r, s.rate)))
}

// String names the middleware with its rate, for route lists.
func (s sampleRate) String() string {
	return "nightwatch.SampleRate(" + strconv.FormatFloat(s.rate, 'f', -1, 64) + ")"
}

// SampleTask is a scheduled task hook that samples the task at rate instead
// of NIGHTWATCH_SCHEDULED_TASK_SAMPLE_RATE, as Sample::rate does for
// scheduled tasks:
//
//	s.Command("reports:generate").Daily().Before(nightwatch.SampleTask(0.5))
func SampleTask(rate float64) func(ctx context.Context) error {
	return func(ctx context.Context) error {
		Sample(ctx, rate)

		return nil
	}
}
