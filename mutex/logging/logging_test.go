package logging

import (
	"context"
	"errors"
	"testing"

	"github.com/gustavogitzel/golphin/mutex"
)

type level string

const (
	levelDebug level = "debug"
	levelInfo  level = "info"
	levelError level = "error"
)

type record struct {
	level level
	msg   string
}

type recordingLogger struct {
	records []record
}

func (l *recordingLogger) Debug(msg string, _ ...any) {
	l.records = append(l.records, record{levelDebug, msg})
}
func (l *recordingLogger) Info(msg string, _ ...any) {
	l.records = append(l.records, record{levelInfo, msg})
}
func (l *recordingLogger) Warn(msg string, _ ...any) {
	l.records = append(l.records, record{levelError, msg})
}
func (l *recordingLogger) Error(msg string, _ ...any) {
	l.records = append(l.records, record{levelError, msg})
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

func key() mutex.ResourceKey {
	return mutex.ResourceKey{ID: mutex.ResourceID("id-1"), Type: mutex.ResourceType("aggregateA"), TransactionID: mutex.TransactionID("tx-1")}
}

func TestLoggingMiddlewareLockSuccess(t *testing.T) {
	l := &recordingLogger{}
	d := LoggingMiddleware(l)

	wrapped := d.OnLock(func(_ context.Context, _ mutex.ResourceKey) (mutex.LockResult, error) {
		return "token", nil
	})
	if _, err := wrapped(context.Background(), key()); err != nil {
		t.Fatalf("lock: %v", err)
	}

	if len(l.records) != 2 {
		t.Fatalf("records = %d, want 2", len(l.records))
	}
	if l.records[0].msg != "starting lock" || l.records[1].msg != "finished lock" {
		t.Fatalf("msgs = %q, %q", l.records[0].msg, l.records[1].msg)
	}
}

func TestLoggingMiddlewareLockError(t *testing.T) {
	l := &recordingLogger{}
	d := LoggingMiddleware(l)

	wrapped := d.OnLock(func(_ context.Context, _ mutex.ResourceKey) (mutex.LockResult, error) {
		return nil, mutex.LockError{Message: "busy", Cause: errors.New("x")}
	})
	if _, err := wrapped(context.Background(), key()); err == nil {
		t.Fatal("expected error")
	}

	if len(l.records) != 2 {
		t.Fatalf("records = %d, want 2", len(l.records))
	}
	if l.records[1].msg != "error locking resource" || l.records[1].level != levelInfo {
		t.Fatalf("record = %+v, want info error", l.records[1])
	}
}

func TestLoggingMiddlewareLockUnexpectedError(t *testing.T) {
	l := &recordingLogger{}
	d := LoggingMiddleware(l)

	wrapped := d.OnLock(func(_ context.Context, _ mutex.ResourceKey) (mutex.LockResult, error) {
		return nil, errors.New("boom")
	})
	if _, err := wrapped(context.Background(), key()); err == nil {
		t.Fatal("expected error")
	}

	if l.records[1].msg != "error locking resource" || l.records[1].level != levelError {
		t.Fatalf("record = %+v, want error", l.records[1])
	}
}

func TestLoggingMiddlewareReleaseError(t *testing.T) {
	l := &recordingLogger{}
	d := LoggingMiddleware(l)

	wrapped := d.OnRelease(func(_ context.Context, _ mutex.ResourceKey, _ mutex.LockResult) error {
		return errors.New("boom")
	})
	if err := wrapped(context.Background(), key(), "token"); err == nil {
		t.Fatal("expected error")
	}

	if len(l.records) != 2 {
		t.Fatalf("records = %d, want 2", len(l.records))
	}
	if l.records[1].msg != "error releasing resource" || l.records[1].level != levelError {
		t.Fatalf("record = %+v, want error", l.records[1])
	}
}

func TestLoggingMiddlewareReleaseSuccess(t *testing.T) {
	l := &recordingLogger{}
	d := LoggingMiddleware(l)

	wrapped := d.OnRelease(func(_ context.Context, _ mutex.ResourceKey, _ mutex.LockResult) error {
		return nil
	})
	if err := wrapped(context.Background(), key(), "token"); err != nil {
		t.Fatalf("release: %v", err)
	}

	if len(l.records) != 2 {
		t.Fatalf("records = %d, want 2", len(l.records))
	}
	if l.records[0].msg != "starting release" || l.records[1].msg != "finished release" {
		t.Fatalf("msgs = %q, %q", l.records[0].msg, l.records[1].msg)
	}
}
