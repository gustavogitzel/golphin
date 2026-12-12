// Package zap adapts a *zap.SugaredLogger (or *zap.Logger) to the framework's
// logging.Logger facade. Structured args are passed through as key-value pairs.
package zap

import (
	"context"
	"os"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/gustavogitzel/golphin/logging"
)

// Logger adapts a *zap.SugaredLogger to logging.Logger.
type Logger struct {
	sugared *zap.SugaredLogger
}

// New adapts a *zap.Logger to logging.Logger, sugaring it first.
func New(logger *zap.Logger) logging.Logger {
	if logger == nil {
		logger = zap.NewNop()
	}
	return &Logger{sugared: logger.Sugar()}
}

// NewSugared adapts an already-sugared logger to logging.Logger.
func NewSugared(logger *zap.SugaredLogger) logging.Logger {
	if logger == nil {
		logger = zap.NewNop().Sugar()
	}
	return &Logger{sugared: logger}
}

// NewProductionLogger builds a JSON logger with the caller correctly resolved
// (AddCallerSkip(1) skips this adapter's frame) and an `app` field on every
// entry. The caller supplies the minimum level (e.g. zapcore.DebugLevel to see
// the framework's debug logs, zapcore.InfoLevel for production) and, optionally,
// the write sinks (defaults to stdout when none are given — useful to also tail
// to a file for log collection).
func NewProductionLogger(app string, level zapcore.LevelEnabler, sinks ...zapcore.WriteSyncer) logging.Logger {
	if len(sinks) == 0 {
		sinks = []zapcore.WriteSyncer{zapcore.AddSync(os.Stdout)}
	}
	encoderCfg := zap.NewProductionEncoderConfig()
	cores := make([]zapcore.Core, 0, len(sinks))
	for _, s := range sinks {
		cores = append(cores, zapcore.NewCore(zapcore.NewJSONEncoder(encoderCfg), s, level))
	}
	core := zapcore.NewTee(cores...)
	logger := zap.New(core, zap.AddCallerSkip(1), zap.AddStacktrace(zapcore.ErrorLevel)).With(zap.String("app", app))
	return New(logger)
}

// Sugared returns the underlying *zap.SugaredLogger, for decorators that need to
// inject correlation fields (e.g. Datadog trace ids) before logging — without
// adding an extra caller frame.
func (l *Logger) Sugared() *zap.SugaredLogger { return l.sugared }

// Debug logs at debug level with structured args.
func (l *Logger) Debug(msg string, args ...any) { l.sugared.Debugw(msg, args...) }

// Info logs at info level with structured args.
func (l *Logger) Info(msg string, args ...any) { l.sugared.Infow(msg, args...) }

// Warn logs at warn level with structured args.
func (l *Logger) Warn(msg string, args ...any) { l.sugared.Warnw(msg, args...) }

// Error logs at error level with structured args.
func (l *Logger) Error(msg string, args ...any) { l.sugared.Errorw(msg, args...) }

// The *Context variants have no trace correlation in this vendor-neutral
// adapter, so they delegate to the plain methods. Backends that want
// log/trace correlation (e.g. Datadog) wrap this Logger and override them.
func (l *Logger) DebugContext(_ context.Context, msg string, args ...any) { l.Debug(msg, args...) }
func (l *Logger) InfoContext(_ context.Context, msg string, args ...any)  { l.Info(msg, args...) }
func (l *Logger) WarnContext(_ context.Context, msg string, args ...any)  { l.Warn(msg, args...) }
func (l *Logger) ErrorContext(_ context.Context, msg string, args ...any) { l.Error(msg, args...) }

// Compile-time interface compliance.
var _ logging.Logger = (*Logger)(nil)
