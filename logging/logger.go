package logging

import "context"

// Logger is the minimal logging surface the framework consumes.
// It is the framework's logging facade. Each module (commandbus, querybus,
// eventbus, ...) brings its own logging middlewares, but they all consume this
// single Logger type, so the user plugs their logging library once.
// *slog.Logger satisfies it directly — pass slog.Default() or any *slog.Logger.
// For other libraries, adapt them with a thin wrapper, e.g. zap:
//
//	type zapLogger struct{ l *zap.SugaredLogger }
//	func (a zapLogger) Debug(msg string, args ...any) { a.l.Debugw(msg, args...) }
//	func (a zapLogger) Info(msg string, args ...any)  { a.l.Infow(msg, args...) }
//	func (a zapLogger) Warn(msg string, args ...any)  { a.l.Warnw(msg, args...) }
//	func (a zapLogger) Error(msg string, args ...any) { a.l.Errorw(msg, args...) }
//
// args are structured key-value pairs: key, value, key, value, ...
//
// The *Context variants carry a context.Context so the backend can correlate
// the log entry with an active trace/span (e.g. inject dd.trace_id/dd.span_id).
// Mirrors log/slog's Info vs InfoContext split: the plain methods stay for
// context-free sites (startup, teardown, background goroutines).
type Logger interface {
	Debug(msg string, args ...any)
	Info(msg string, args ...any)
	Warn(msg string, args ...any)
	Error(msg string, args ...any)

	DebugContext(ctx context.Context, msg string, args ...any)
	InfoContext(ctx context.Context, msg string, args ...any)
	WarnContext(ctx context.Context, msg string, args ...any)
	ErrorContext(ctx context.Context, msg string, args ...any)
}

// Noop is a Logger that discards all messages.
var Noop Logger = noopLogger{}

type noopLogger struct{}

func (noopLogger) Debug(string, ...any) {}
func (noopLogger) Info(string, ...any)  {}
func (noopLogger) Warn(string, ...any)  {}
func (noopLogger) Error(string, ...any) {}

func (noopLogger) DebugContext(context.Context, string, ...any) {}
func (noopLogger) InfoContext(context.Context, string, ...any)  {}
func (noopLogger) WarnContext(context.Context, string, ...any)  {}
func (noopLogger) ErrorContext(context.Context, string, ...any) {}
