package nightwatch

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/console"

	"github.com/reusserdesign/laravel-go-nightwatch/agent"
)

// AgentCommand is nightwatch:agent, which runs the Nightwatch agent until
// it's stopped.
type AgentCommand struct {
	core *Core

	listenOn                string
	authConnectionTimeout   float64
	authTimeout             float64
	ingestConnectionTimeout float64
	ingestTimeout           float64
	server                  string
	silent                  bool
}

func (*AgentCommand) Name() string        { return "nightwatch:agent" }
func (*AgentCommand) Description() string { return "Run the Nightwatch agent." }

// LongRunning keeps the agent out of traces, since it runs until stopped.
func (*AgentCommand) LongRunning() bool { return true }

func (a *AgentCommand) Flags(f *flag.FlagSet) {
	f.StringVar(&a.listenOn, "listen-on", "", "The address to listen on [default: NIGHTWATCH_INGEST_URI]")
	f.Float64Var(&a.authConnectionTimeout, "auth-connection-timeout", 0, "Seconds to wait to connect when authenticating [default: 5]")
	f.Float64Var(&a.authTimeout, "auth-timeout", 0, "Seconds to wait for authentication [default: 10]")
	f.Float64Var(&a.ingestConnectionTimeout, "ingest-connection-timeout", 0, "Seconds to wait to connect when sending records [default: 5]")
	f.Float64Var(&a.ingestTimeout, "ingest-timeout", 0, "Seconds to wait when sending records [default: 10]")
	f.StringVar(&a.server, "server", "", "The name of this server [default: NIGHTWATCH_SERVER]")
	f.BoolVar(&a.silent, "silent", false, "Do not output any message")
}

func (a *AgentCommand) Run(ctx context.Context, c *console.Console) error {
	cfg := a.core.config
	level := agent.ParseLogLevel(strings.ToLower(cfg.AgentLogLevel))
	switch {
	case a.silent:
		level = agent.LogSilent
	case c.Verbosity == console.Quiet:
		level = agent.LogError
	case c.Verbosity >= console.Verbose:
		level = agent.LogVerbose
	}
	err := agent.Run(ctx, agent.Config{
		Token:                   cfg.Token,
		BaseURL:                 cfg.BaseURL,
		ListenOn:                cmp.Or(a.listenOn, cfg.Ingest.URI),
		BasePath:                a.core.root,
		SocketMode:              cfg.Ingest.SocketMode,
		AuthConnectionTimeout:   seconds(a.authConnectionTimeout),
		AuthTimeout:             seconds(a.authTimeout),
		IngestConnectionTimeout: seconds(a.ingestConnectionTimeout),
		IngestTimeout:           seconds(a.ingestTimeout),
		Server:                  cmp.Or(a.server, cfg.Server),
		Version:                 Version,
		LogLevel:                level,
		Stdout:                  c.Stdout(),
		Stderr:                  c.Stderr(),
	})
	if errors.Is(err, agent.ErrPayloadVersionChanged) {
		return nil
	}

	return err
}

func seconds(s float64) time.Duration {
	return time.Duration(s * float64(time.Second))
}

// StatusCommand is nightwatch:status, which checks that the agent is
// running and accepting connections.
type StatusCommand struct{ core *Core }

func (*StatusCommand) Name() string { return "nightwatch:status" }
func (*StatusCommand) Description() string {
	return "Get the current status of the Nightwatch agent."
}

func (s *StatusCommand) Run(_ context.Context, c *console.Console) error {
	if !s.core.Enabled() {
		c.Error("Nightwatch is disabled")

		return console.Exit(1)
	}
	if err := s.core.Ping(); err != nil {
		c.Error(err.Error())

		return console.Exit(1)
	}
	c.Info("The Nightwatch agent is running and accepting connections")

	return nil
}

// DeployCommand is nightwatch:deploy, which tells Nightwatch about a
// deploy.
type DeployCommand struct {
	core *Core

	ref       string
	name      string
	url       string
	timestamp string
}

func (*DeployCommand) Name() string        { return "nightwatch:deploy" }
func (*DeployCommand) Description() string { return "Send deployment metadata to Nightwatch." }

func (d *DeployCommand) Flags(f *flag.FlagSet) {
	f.StringVar(&d.ref, "ref", "", "The git ref (tag or hash) of the deploy")
	f.StringVar(&d.name, "name", "", "The human-readable name of the deploy")
	f.StringVar(&d.url, "url", "", "A URL with information related to the deploy")
	f.StringVar(&d.timestamp, "timestamp", "", "The timestamp of the deploy [default: now]")
}

func (*DeployCommand) Arguments() []laravel.Argument {
	return []laravel.Argument{{Name: "deploy", Description: "A unique value for the deploy [default: NIGHTWATCH_DEPLOY]"}}
}

func (d *DeployCommand) Run(ctx context.Context, c *console.Console) error {
	cfg := d.core.config
	deploy := cfg.Deployment
	if len(c.Args) > 0 {
		deploy = c.Args[0]
	}
	if deploy == "" {
		c.Error("Please configure the [NIGHTWATCH_DEPLOY] environment variable.")

		return nil
	}
	if cfg.Token == "" {
		c.Error("Please configure the [NIGHTWATCH_TOKEN] environment variable.")

		return nil
	}
	at := time.Now()
	if d.timestamp != "" {
		parsed, err := parseTimestamp(d.timestamp)
		if err != nil {
			c.Errorf("Deployment could not be sent to Nightwatch: %v", err)

			return nil
		}
		at = parsed
	}

	body, _ := json.Marshal(map[string]any{
		"timestamp": at.UTC().Format("2006-01-02 15:04:05.000000"),
		"deploy":    deploy,
		"ref":       nullable(d.ref),
		"name":      nullable(d.name),
		"url":       nullable(d.url),
	})
	if err := postDeployment(ctx, strings.TrimRight(cfg.BaseURL, "/")+"/api/deployments", cfg.Token, body); err != nil {
		c.Errorf("Deployment could not be sent to Nightwatch: %v", err)

		return nil
	}
	c.Info("Deployment sent to Nightwatch successfully.")

	return nil
}

func nullable(value string) any {
	if value == "" {
		return nil
	}

	return value
}

// parseTimestamp reads a timestamp as Carbon::parse reads the common forms.
func parseTimestamp(value string) (time.Time, error) {
	for _, layout := range []string{time.RFC3339Nano, "2006-01-02 15:04:05.999999", "2006-01-02 15:04:05", "2006-01-02"} {
		if t, err := time.Parse(layout, value); err == nil {
			return t, nil
		}
	}
	if unix, err := strconv.ParseInt(value, 10, 64); err == nil {
		return time.Unix(unix, 0), nil
	}

	return time.Time{}, fmt.Errorf("the timestamp %q isn't a date", value)
}

func postDeployment(ctx context.Context, url, token string, body []byte) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode < 400 {
		return nil
	}
	answer, _ := io.ReadAll(io.LimitReader(res.Body, 1<<20))
	var decoded struct {
		Message string `json:"message"`
	}
	message := fmt.Sprintf("[%d] %s", res.StatusCode, answer)
	if json.Unmarshal(answer, &decoded) == nil && decoded.Message != "" {
		message = decoded.Message
	}
	if len(message) > 1000 {
		message = message[:1000] + "[...]"
	}

	return errors.New(message)
}
