package logging

import (
	"context"
	"fmt"
	"log"
	"strings"
)

// StdLogger adapts a *log.Logger (stdlib) to the Logger interface, rendering
// each call as "LEVEL msg key=value ...".
type StdLogger struct {
	logger *log.Logger
}

// NewStdLogger wraps a *log.Logger as a Logger.
func NewStdLogger(logger *log.Logger) *StdLogger {
	return &StdLogger{logger: logger}
}

func (l *StdLogger) Debug(msg string, args ...any) { l.log("DEBUG", msg, args...) }
func (l *StdLogger) Info(msg string, args ...any)  { l.log("INFO", msg, args...) }
func (l *StdLogger) Warn(msg string, args ...any)  { l.log("WARN", msg, args...) }
func (l *StdLogger) Error(msg string, args ...any) { l.log("ERROR", msg, args...) }

// The *Context variants have no trace correlation in the stdlib backend, so
// they delegate to the plain methods.
func (l *StdLogger) DebugContext(_ context.Context, msg string, args ...any) { l.Debug(msg, args...) }
func (l *StdLogger) InfoContext(_ context.Context, msg string, args ...any)  { l.Info(msg, args...) }
func (l *StdLogger) WarnContext(_ context.Context, msg string, args ...any)  { l.Warn(msg, args...) }
func (l *StdLogger) ErrorContext(_ context.Context, msg string, args ...any) { l.Error(msg, args...) }

func (l *StdLogger) log(level, msg string, args ...any) {
	var b strings.Builder
	b.WriteString(level)
	b.WriteString(" ")
	b.WriteString(msg)
	for i := 0; i+1 < len(args); i += 2 {
		b.WriteString(" ")
		fmt.Fprint(&b, args[i])
		b.WriteString("=")
		fmt.Fprint(&b, args[i+1])
	}
	l.logger.Println(b.String())
}
