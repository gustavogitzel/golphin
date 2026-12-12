package logging

import (
	"context"
	"errors"
	"testing"

	"github.com/gustavogitzel/golphin/logging"
	"github.com/gustavogitzel/golphin/relay"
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

func TestLoggingWorkerMiddlewareNonEmptyBatch(t *testing.T) {
	l := &recordingLogger{}
	mw := LoggingWorkerMiddleware(l)

	next := relay.WorkerExecuteFunc(func(context.Context) (int, error) { return 3, nil })
	_, err := mw(next)(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if l.count("info") != 1 {
		t.Fatalf("info logs = %d, want 1", l.count("info"))
	}
	if l.count("error") != 0 {
		t.Fatalf("error logs = %d, want 0", l.count("error"))
	}
}

func TestLoggingWorkerMiddlewareErrorBatch(t *testing.T) {
	l := &recordingLogger{}
	mw := LoggingWorkerMiddleware(l)

	wantErr := errors.New("publish failed")
	next := relay.WorkerExecuteFunc(func(context.Context) (int, error) { return 0, wantErr })
	_, err := mw(next)(context.Background())
	if !errors.Is(err, wantErr) {
		t.Fatalf("err = %v, want %v", err, wantErr)
	}
	if l.count("error") != 1 {
		t.Fatalf("error logs = %d, want 1", l.count("error"))
	}
	if l.count("info") != 0 {
		t.Fatalf("info logs = %d, want 0", l.count("info"))
	}
}

func TestLoggingWorkerMiddlewareEmptyBatchSilent(t *testing.T) {
	l := &recordingLogger{}
	mw := LoggingWorkerMiddleware(l)

	next := relay.WorkerExecuteFunc(func(context.Context) (int, error) { return 0, nil })
	_, err := mw(next)(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if l.count("info") != 0 {
		t.Fatalf("info logs = %d, want 0 (empty poll silent)", l.count("info"))
	}
	if l.count("error") != 0 {
		t.Fatalf("error logs = %d, want 0", l.count("error"))
	}
}
