package logging

import (
	"context"
	"errors"
	"testing"

	"github.com/gustavogitzel/golphin/mutex/redis"
)

type record struct {
	msg string
}

type recordingLogger struct {
	errors []record
}

func (l *recordingLogger) Debug(string, ...any) {}
func (l *recordingLogger) Info(string, ...any)  {}
func (l *recordingLogger) Warn(string, ...any)  {}
func (l *recordingLogger) Error(msg string, _ ...any) {
	l.errors = append(l.errors, record{msg: msg})
}

func (l *recordingLogger) DebugContext(_ context.Context, msg string, args ...any) {
	l.Debug(msg, args...)
}
func (l *recordingLogger) InfoContext(_ context.Context, msg string, args ...any) {
	l.Info(msg, args...)
}
func (l *recordingLogger) WarnContext(_ context.Context, msg string, args ...any) {
	l.Warn(msg, args...)
}
func (l *recordingLogger) ErrorContext(_ context.Context, msg string, args ...any) {
	l.Error(msg, args...)
}

func TestLoggingMiddlewareError(t *testing.T) {
	l := &recordingLogger{}
	mw := LoggingMiddleware(l)

	wrapped := mw(func(ctx context.Context, address string, command redis.RedisCommand) (any, error) {
		return nil, errors.New("boom")
	})
	if _, err := wrapped(context.Background(), "localhost:6379", redis.CommandEval); err == nil {
		t.Fatal("expected error")
	}

	if len(l.errors) != 1 {
		t.Fatalf("errors = %d, want 1", len(l.errors))
	}
	if l.errors[0].msg != "error executing redis command" {
		t.Fatalf("msg = %q", l.errors[0].msg)
	}
}

func TestLoggingMiddlewareSuccess(t *testing.T) {
	l := &recordingLogger{}
	mw := LoggingMiddleware(l)

	wrapped := mw(func(ctx context.Context, address string, command redis.RedisCommand) (any, error) {
		return int64(1), nil
	})
	if _, err := wrapped(context.Background(), "localhost:6379", redis.CommandEval); err != nil {
		t.Fatalf("decorate: %v", err)
	}

	if len(l.errors) != 0 {
		t.Fatalf("errors = %d, want 0", len(l.errors))
	}
}
