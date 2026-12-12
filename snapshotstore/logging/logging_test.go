package logging

import (
	"context"
	"errors"
	"testing"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/snapshotstore"
)

type testID string

func (id testID) String() string { return string(id) }

type stubAggregateRegistry struct{}

func (stubAggregateRegistry) FindByAggregateID(id golphin.AggregateID) (golphin.AggregateMetadata, error) {
	return golphin.AggregateMetadata{Name: "test"}, nil
}

type logEntry struct {
	level string
	msg   string
	args  []any
}

type recordingLogger struct {
	entries []logEntry
}

func (l *recordingLogger) Debug(msg string, args ...any) {
	l.entries = append(l.entries, logEntry{"debug", msg, args})
}
func (l *recordingLogger) Info(msg string, args ...any) {
	l.entries = append(l.entries, logEntry{"info", msg, args})
}
func (l *recordingLogger) Warn(msg string, args ...any) {
	l.entries = append(l.entries, logEntry{"warn", msg, args})
}
func (l *recordingLogger) Error(msg string, args ...any) {
	l.entries = append(l.entries, logEntry{"error", msg, args})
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

func (l *recordingLogger) count(level string) int {
	n := 0
	for _, e := range l.entries {
		if e.level == level {
			n++
		}
	}
	return n
}

func TestLoggingMiddlewareSaveSuccess(t *testing.T) {
	logger := &recordingLogger{}
	d := LoggingMiddleware(logger, stubAggregateRegistry{})

	wrapped := d.SaveSnapshot(func(_ context.Context, _ snapshotstore.SnapshotStoreID, _ golphin.AggregateID, _ snapshotstore.RawAggregateSnapshot) error {
		return nil
	})
	if err := wrapped(context.Background(), "store-1", testID("agg-1"), snapshotstore.RawAggregateSnapshot{Version: 1}); err != nil {
		t.Fatalf("save: %v", err)
	}
	if logger.count("debug") != 2 || logger.count("error") != 0 {
		t.Fatalf("debug=%d error=%d, want 2 0", logger.count("debug"), logger.count("error"))
	}
}

func TestLoggingMiddlewareSaveFailed(t *testing.T) {
	logger := &recordingLogger{}
	d := LoggingMiddleware(logger, stubAggregateRegistry{})

	wrapped := d.SaveSnapshot(func(_ context.Context, _ snapshotstore.SnapshotStoreID, _ golphin.AggregateID, _ snapshotstore.RawAggregateSnapshot) error {
		return errors.New("boom")
	})
	if err := wrapped(context.Background(), "store-1", testID("agg-1"), snapshotstore.RawAggregateSnapshot{Version: 1}); err == nil {
		t.Fatal("expected error")
	}
	if logger.count("error") != 1 {
		t.Fatalf("error entries = %d, want 1", logger.count("error"))
	}
}

func TestLoggingMiddlewareFindSuccess(t *testing.T) {
	logger := &recordingLogger{}
	d := LoggingMiddleware(logger, stubAggregateRegistry{})

	wrapped := d.FindSnapshot(func(_ context.Context, _ snapshotstore.SnapshotStoreID, _ golphin.AggregateID) (*snapshotstore.RawAggregateSnapshot, error) {
		return &snapshotstore.RawAggregateSnapshot{Version: 2}, nil
	})
	if _, err := wrapped(context.Background(), "store-1", testID("agg-1")); err != nil {
		t.Fatalf("find: %v", err)
	}
	if logger.count("debug") != 2 {
		t.Fatalf("debug entries = %d, want 2", logger.count("debug"))
	}
}

func TestLoggingMiddlewareFindNotFound(t *testing.T) {
	logger := &recordingLogger{}
	d := LoggingMiddleware(logger, stubAggregateRegistry{})

	wrapped := d.FindSnapshot(func(_ context.Context, _ snapshotstore.SnapshotStoreID, _ golphin.AggregateID) (*snapshotstore.RawAggregateSnapshot, error) {
		return nil, nil
	})
	if _, err := wrapped(context.Background(), "store-1", testID("agg-1")); err != nil {
		t.Fatalf("find: %v", err)
	}
	if logger.count("debug") != 2 {
		t.Fatalf("debug entries = %d, want 2", logger.count("debug"))
	}
}

func TestLoggingMiddlewareFindLatestSuccess(t *testing.T) {
	logger := &recordingLogger{}
	d := LoggingMiddleware(logger, stubAggregateRegistry{})

	wrapped := d.FindLatestVersion(func(_ context.Context, _ snapshotstore.SnapshotStoreID, _ golphin.AggregateID) (golphin.Version, error) {
		return 7, nil
	})
	if _, err := wrapped(context.Background(), "store-1", testID("agg-1")); err != nil {
		t.Fatalf("find latest: %v", err)
	}
	if logger.count("debug") != 2 {
		t.Fatalf("debug entries = %d, want 2", logger.count("debug"))
	}
}

func TestLoggingMiddlewareRemoveSuccess(t *testing.T) {
	logger := &recordingLogger{}
	d := LoggingMiddleware(logger, stubAggregateRegistry{})

	wrapped := d.RemoveSnapshot(func(_ context.Context, _ snapshotstore.SnapshotStoreID, _ golphin.AggregateID, _ *golphin.Version) error {
		return nil
	})
	if err := wrapped(context.Background(), "store-1", testID("agg-1"), nil); err != nil {
		t.Fatalf("remove: %v", err)
	}
	if logger.count("debug") != 2 {
		t.Fatalf("debug entries = %d, want 2", logger.count("debug"))
	}
}

func TestLoggingMiddlewareCoversEveryOperation(t *testing.T) {
	d := LoggingMiddleware(&recordingLogger{}, stubAggregateRegistry{})
	if d.SaveSnapshot == nil || d.FindSnapshot == nil || d.RemoveSnapshot == nil || d.FindLatestVersion == nil {
		t.Fatal("LoggingMiddleware must cover every snapshot store operation")
	}
}
