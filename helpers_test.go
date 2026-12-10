package nightwatch_test

import (
	"log/slog"
	"maps"
	"strconv"
	"testing"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/db"
	"go.laravel.com/db/sqlite"
	"go.laravel.com/laraveltest"
	"go.laravel.com/routing"

	nightwatch "github.com/reusserdesign/laravel-go-nightwatch"
	"github.com/reusserdesign/laravel-go-nightwatch/nightwatchtest"
)

// User is the test application's user.
type User struct {
	ID    int64
	Name  string
	Email string
}

func (u User) AuthIdentifier() string {
	return strconv.FormatInt(u.ID, 10)
}

func (u User) AuthPassword() string {
	return ""
}

func (u User) AuthRememberToken() string {
	return ""
}

// loggerPackage hands tests the application's logger, as Laravel installs
// it as slog's default only when the application runs.
type loggerPackage struct{ logger *slog.Logger }

func (p *loggerPackage) Register(app *laravel.Registrar) error {
	app.LogHandler(func(next slog.Handler) slog.Handler {
		p.logger = slog.New(next)

		return next
	})

	return nil
}

// app is a test application with Nightwatch installed and pointed at a fake
// agent.
type app struct {
	*laraveltest.Client
	agent  *nightwatchtest.Agent
	logger *loggerPackage
}

type setup struct {
	routes    func(route *routing.Router)
	api       func(route *routing.Router)
	configure []func(cfg *nightwatch.Config)
	env       map[string]string
	options   []laraveltest.Option
	change    func(options *laravel.Options)
	package_  laravel.Package
}

// log returns the application's logger.
func (a *app) log() *slog.Logger { return a.logger.logger }

func newApp(t *testing.T, s setup) *app {
	t.Helper()
	agent := nightwatchtest.NewAgent(t)
	env := map[string]string{"DATABASE_URL": "sqlite::memory:", "NIGHTWATCH_SERVER": "web-1", "NIGHTWATCH_DEPLOY": "v1.2.3"}
	maps.Copy(env, agent.Env())
	maps.Copy(env, s.env)

	logs := &loggerPackage{}
	pkg := s.package_
	if pkg == nil {
		pkg = nightwatch.New[User](s.configure...)
	}
	options := laravel.Options{
		Drivers:  []db.Driver{sqlite.Driver},
		Packages: []laravel.Package{pkg, logs},
		Routes: laravel.Routes{
			Web: func(route *routing.Router, _ *config.Config) {
				if s.routes != nil {
					s.routes(route)
				}
			},
			API: func(route *routing.Router, _ *config.Config) {
				if s.api != nil {
					s.api(route)
				}
			},
		},
	}
	if s.change != nil {
		s.change(&options)
	}
	with := append([]laraveltest.Option{laraveltest.Env(env)}, s.options...)

	return &app{Client: laraveltest.New(t, options, with...), agent: agent, logger: logs}
}
