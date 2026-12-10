// Package nightwatch is the Laravel Nightwatch agent client for Laravel for
// Go, after laravel/nightwatch: it records an application's requests,
// queries, cache events, commands, scheduled tasks, job attempts, queued
// jobs, exceptions, logs, mail, notifications, outgoing requests, and users,
// and sends them to the local Nightwatch agent that nightwatch:agent runs,
// which ships them to Nightwatch.
//
// Install it in bootstrap/app.go for the application's user type:
//
//	Packages: []laravel.Package{nightwatch.New[models.User]()},
//
// then run the agent beside the application with NIGHTWATCH_TOKEN set:
//
//	laravel nightwatch:agent
package nightwatch

import (
	"context"
	"log/slog"
	"reflect"
	"sync"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/auth"
	"go.laravel.com/config"
	"go.laravel.com/web"
)

// Nightwatch is the package, for the application's user type U, whose ID,
// name, and email the user records carry.
type Nightwatch[U auth.Authenticatable] struct {
	configure []func(cfg *Config)
	users     auth.Users[U]
	details   func(ctx context.Context, user *U) UserDetails
}

// New returns the package. Each configure function changes the settings
// read from the environment.
func New[U auth.Authenticatable](configure ...func(cfg *Config)) *Nightwatch[U] {
	return &Nightwatch[U]{configure: configure, users: auth.ModelUsers[U]{}}
}

// WithUsers finds users by ID with users, such as the application's own
// auth.Users, when a request's user is only known from its session.
func (n *Nightwatch[U]) WithUsers(users auth.Users[U]) *Nightwatch[U] {
	n.users = users

	return n
}

// WithUserDetails names users in user records with details, as
// Nightwatch::user does. By default a user's name is its Name field and
// its username its Email field.
func (n *Nightwatch[U]) WithUserDetails(details func(ctx context.Context, user *U) UserDetails) *Nightwatch[U] {
	n.details = details

	return n
}

// Register installs the package: the nightwatch:agent, nightwatch:status,
// and nightwatch:deploy commands, and, when NIGHTWATCH_ENABLED isn't false,
// the log handler, middleware, listeners, and report hook that record the
// application's work.
func (n *Nightwatch[U]) Register(app *laravel.Registrar) error {
	cfg := configFromEnv(app.Env(), app.Config())
	for _, change := range n.configure {
		change(&cfg)
	}
	c := newCore(cfg, config.Root())
	c.user = n.userOf
	c.users = n.cachedUsers()

	app.Services(c)
	app.Commands(&AgentCommand{core: c}, &StatusCommand{core: c}, &DeployCommand{core: c})
	if !cfg.Enabled {
		return nil
	}

	app.LogHandler(func(next slog.Handler) slog.Handler {
		return &handler{next: next, core: c}
	})
	app.Middleware(func(m *laravel.Middleware) {
		m.Global.Prepend(requests{core: c})
		m.Web.Append(stages{})
		m.API.Append(stages{})
	})
	app.Listeners(
		laravel.ListenAtDispatch(c.jobProcessed),
		laravel.ListenAtDispatch(c.taskStarting),
		laravel.ListenAtDispatch(c.taskFinished),
		laravel.ListenAtDispatch(c.taskSkipped),
		laravel.ListenAtDispatch(c.taskFailed),
	)
	app.Errors(web.Errors{Report: c.report})

	return nil
}

// userOf returns the ID and details of the user authenticated in ctx.
func (n *Nightwatch[U]) userOf(ctx context.Context) (string, *UserDetails) {
	id := auth.ID(ctx)
	if id == "" {
		return "", nil
	}
	user := authenticated[U](ctx)
	if user == nil {
		return id, nil
	}
	details := n.detailsOf(ctx, user)

	return id, &details
}

// authenticated returns the user authenticated in ctx, or nil when ctx's
// guard authenticates another type.
func authenticated[U auth.Authenticatable](ctx context.Context) (user *U) {
	defer func() {
		if recover() != nil {
			user = nil
		}
	}()

	return auth.User[U](ctx)
}

func (n *Nightwatch[U]) detailsOf(ctx context.Context, user *U) UserDetails {
	if n.details != nil {
		return n.details(ctx, user)
	}
	v := reflect.Indirect(reflect.ValueOf(user))
	field := func(name string) string {
		if v.Kind() != reflect.Struct {
			return ""
		}
		f := v.FieldByName(name)
		if f.IsValid() && f.Kind() == reflect.String {
			return f.String()
		}

		return ""
	}

	return UserDetails{Name: field("Name"), Username: field("Email")}
}

// cachedUsers finds users' details by ID, remembering each for five
// minutes so requests known only by their session don't each query.
func (n *Nightwatch[U]) cachedUsers() func(ctx context.Context, id string) *UserDetails {
	type entry struct {
		details *UserDetails
		at      time.Time
	}
	var (
		mu    sync.Mutex
		cache = map[string]entry{}
	)

	return func(ctx context.Context, id string) *UserDetails {
		mu.Lock()
		if e, ok := cache[id]; ok && time.Since(e.at) < 5*time.Minute {
			mu.Unlock()

			return e.details
		}
		mu.Unlock()

		details := n.find(ctx, id)

		mu.Lock()
		defer mu.Unlock()
		if len(cache) > 10_000 {
			clear(cache)
		}
		cache[id] = entry{details: details, at: time.Now()}

		return details
	}
}

// find loads a user's details, or returns nil when the user can't be found.
func (n *Nightwatch[U]) find(ctx context.Context, id string) (details *UserDetails) {
	defer func() {
		if recover() != nil {
			details = nil
		}
	}()
	user, err := n.users.Find(ctx, id)
	if err != nil || user == nil {
		return nil
	}
	d := n.detailsOf(ctx, user)

	return &d
}
