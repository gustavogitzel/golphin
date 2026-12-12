package logging

import (
	"context"
	"errors"
	"testing"

	"github.com/gustavogitzel/golphin/logging"
	"github.com/gustavogitzel/golphin/projection"
)

type logEntry struct {
	level string
	msg   string
}

type recordingLogger struct {
	entries []logEntry
}

func (l *recordingLogger) Debug(string, ...any) {}
func (l *recordingLogger) Info(msg string, _ ...any) {
	l.entries = append(l.entries, logEntry{"info", msg})
}
func (l *recordingLogger) Warn(string, ...any) {}
func (l *recordingLogger) Error(msg string, _ ...any) {
	l.entries = append(l.entries, logEntry{"error", msg})
}
func (l *recordingLogger) DebugContext(context.Context, string, ...any) {}
func (l *recordingLogger) InfoContext(_ context.Context, msg string, args ...any) {
	l.Info(msg, args...)
}
func (l *recordingLogger) WarnContext(context.Context, string, ...any) {}
func (l *recordingLogger) ErrorContext(_ context.Context, msg string, args ...any) {
	l.Error(msg, args...)
}

func (l *recordingLogger) count(level string) int {
	n := 0
	for _, e := range l.entries {
		if e.level == level {
			n++
		}
	}
	return n
}

var _ logging.Logger = (*recordingLogger)(nil)

func TestLoggingProjectionMiddlewareNonEmptyBatch(t *testing.T) {
	l := &recordingLogger{}
	mw := LoggingProjectionMiddleware(l)("order-summary")

	next := projection.ExecuteFunc(func(context.Context) (int, error) { return 3, nil })
	if _, err := mw(next)(context.Background()); err != nil {
		t.Fatal(err)
	}
	if l.count("info") != 1 {
		t.Fatalf("info logs = %d, want 1", l.count("info"))
	}
	if l.count("error") != 0 {
		t.Fatalf("error logs = %d, want 0", l.count("error"))
	}
}

func TestLoggingProjectionMiddlewareErrorBatch(t *testing.T) {
	l := &recordingLogger{}
	mw := LoggingProjectionMiddleware(l)("order-summary")

	wantErr := errors.New("apply failed")
	next := projection.ExecuteFunc(func(context.Context) (int, error) { return 0, wantErr })
	if _, err := mw(next)(context.Background()); !errors.Is(err, wantErr) {
		t.Fatalf("err = %v, want %v", err, wantErr)
	}
	if l.count("error") != 1 {
		t.Fatalf("error logs = %d, want 1", l.count("error"))
	}
	if l.count("info") != 0 {
		t.Fatalf("info logs = %d, want 0", l.count("info"))
	}
}

func TestLoggingProjectionMiddlewareEmptyBatchSilent(t *testing.T) {
	l := &recordingLogger{}
	mw := LoggingProjectionMiddleware(l)("order-summary")

	next := projection.ExecuteFunc(func(context.Context) (int, error) { return 0, nil })
	if _, err := mw(next)(context.Background()); err != nil {
		t.Fatal(err)
	}
	if l.count("info") != 0 || l.count("error") != 0 {
		t.Fatalf("empty poll should be silent, got info=%d error=%d", l.count("info"), l.count("error"))
	}
}
