// Package observability wires the example's Datadog-specific logging: it builds
// a production logger (via the framework's logging/zap) and decorates it with
// Datadog log/trace correlation (dd.trace_id / dd.span_id) on the *Context
// methods. Tracing itself lives in the framework's datadog package
// (datadog.Start).
package observability

import (
	"context"
	"os"
	"strconv"

	"github.com/gustavogitzel/golphin/logging"
	zappkg "github.com/gustavogitzel/golphin/logging/zap"
	"go.uber.org/zap/zapcore"
	"gopkg.in/DataDog/dd-trace-go.v1/ddtrace/tracer"
)

// NewLogger builds a structured JSON logger writing to stdout and, when Datadog
// is enabled (DD_ENV set), also to logs/<app>.log so the agent can tail the file
// and forward it. The app name is attached; the minimum level is read from the
// LOG_LEVEL env (default info).
func NewLogger(app string) logging.Logger {
	level := zapcore.InfoLevel
	if lvl := os.Getenv("LOG_LEVEL"); lvl != "" {
		if parsed, err := zapcore.ParseLevel(lvl); err == nil {
			level = parsed
		}
	}
	sinks := []zapcore.WriteSyncer{zapcore.AddSync(os.Stdout)}
	if os.Getenv("DD_ENV") != "" {
		if file, err := openLogFile(app); err == nil {
			sinks = append(sinks, zapcore.AddSync(file))
		}
	}
	base := zappkg.NewProductionLogger(app, level, sinks...)
	return &ddLogger{Logger: base.(*zappkg.Logger)}
}

// ddLogger decorates the framework's zap adapter with Datadog log/trace
// correlation on the *Context methods. It embeds the adapter (inheriting the
// plain methods) and injects dd.trace_id / dd.span_id directly on the sugared
// logger, so the caller frame is preserved.
type ddLogger struct {
	*zappkg.Logger
}

func (l *ddLogger) DebugContext(ctx context.Context, msg string, args ...any) {
	l.Sugared().Debugw(msg, withTrace(ctx, args)...)
}
func (l *ddLogger) InfoContext(ctx context.Context, msg string, args ...any) {
	l.Sugared().Infow(msg, withTrace(ctx, args)...)
}
func (l *ddLogger) WarnContext(ctx context.Context, msg string, args ...any) {
	l.Sugared().Warnw(msg, withTrace(ctx, args)...)
}
func (l *ddLogger) ErrorContext(ctx context.Context, msg string, args ...any) {
	l.Sugared().Errorw(msg, withTrace(ctx, args)...)
}

// withTrace appends dd.trace_id and dd.span_id from the active Datadog span in
// ctx. No-op when there is no span, so plain (non-correlated) sites just pass
// their args through unchanged.
func withTrace(ctx context.Context, args []any) []any {
	span, ok := tracer.SpanFromContext(ctx)
	if !ok {
		return args
	}
	sctx := span.Context()
	return append(args,
		"dd.trace_id", strconv.FormatUint(sctx.TraceID(), 10),
		"dd.span_id", strconv.FormatUint(sctx.SpanID(), 10),
	)
}

var _ logging.Logger = (*ddLogger)(nil)

func openLogFile(app string) (*os.File, error) {
	dir := os.Getenv("GOLPHIN_LOG_DIR")
	if dir == "" {
		dir = "logs"
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return os.OpenFile(dir+"/"+app+".log", os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
}
