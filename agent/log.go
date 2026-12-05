package agent

import (
	"fmt"
	"io"
	"sync"
	"time"
)

// LogLevel is how much the agent writes, after NIGHTWATCH_AGENT_LOG_LEVEL.
type LogLevel int

const (
	// LogInfo writes information and errors, the default.
	LogInfo LogLevel = iota
	// LogVerbose also writes debugging lines (verbose).
	LogVerbose
	// LogError writes errors only (error, or --quiet).
	LogError
	// LogSilent writes nothing (critical, or --silent).
	LogSilent
)

// ParseLogLevel reads NIGHTWATCH_AGENT_LOG_LEVEL: verbose, error, critical,
// or anything else for the default.
func ParseLogLevel(value string) LogLevel {
	switch value {
	case "verbose", "VERBOSE":
		return LogVerbose
	case "error", "ERROR":
		return LogError
	case "critical", "CRITICAL":
		return LogSilent
	default:
		return LogInfo
	}
}

// logger writes the agent's lines as the PHP agent does:
// 2026-12-04 10:00:00 [INFO] message.
type logger struct {
	mu    sync.Mutex
	out   io.Writer
	err   io.Writer
	level LogLevel
	now   func() time.Time
}

func (l *logger) write(to io.Writer, label, message string) {
	if to == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	fmt.Fprintf(to, "%s [%s] %s\n", l.now().Format(time.DateTime), label, message)
}

func (l *logger) debug(message string) {
	if l.level == LogVerbose {
		l.write(l.out, "DEBUG", message)
	}
}

func (l *logger) info(message string) {
	if l.level == LogInfo || l.level == LogVerbose {
		l.write(l.out, "INFO", message)
	}
}

func (l *logger) error(message string) {
	if l.level != LogSilent {
		l.write(l.err, "ERROR", message)
	}
}

// seconds formats a duration as the PHP agent's round($duration, 3).
func seconds(d time.Duration) string {
	return fmt.Sprintf("%gs", float64(d.Round(time.Millisecond).Milliseconds())/1000)
}
