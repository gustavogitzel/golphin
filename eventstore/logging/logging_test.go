package logging

import (
	"context"
	"errors"
	"testing"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventstore"
)

// --- test identity ---

type testID string

func (id testID) String() string { return string(id) }

type stubAggregateRegistry struct{}

func (stubAggregateRegistry) FindByAggregateID(id golphin.AggregateID) (golphin.AggregateMetadata, error) {
	return golphin.AggregateMetadata{Name: "test"}, nil
}

// --- recording logger ---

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

func argString(e logEntry, key string) string {
	for i := 0; i+1 < len(e.args); i += 2 {
		if k, ok := e.args[i].(string); ok && k == key {
			if v, ok := e.args[i+1].(string); ok {
				return v
			}
		}
	}
	return ""
}

// --- append ---

func TestLoggingMiddlewareAppendSuccess(t *testing.T) {
	logger := &recordingLogger{}
	d := LoggingMiddleware(logger, stubAggregateRegistry{})

	wrapped := d.AppendToStream(func(_ context.Context, _ eventstore.EventStoreID, _ golphin.AggregateID, _ eventstore.RawEventStreamVersion) error {
		return nil
	})
	if err := wrapped(context.Background(), "store-1", testID("agg-1"), eventstore.RawEventStreamVersion{Version: 1, TotalEvents: 2}); err != nil {
		t.Fatalf("append: %v", err)
	}

	if logger.count("debug") != 2 {
		t.Fatalf("debug entries = %d, want 2", logger.count("debug"))
	}
	if logger.count("error") != 0 {
		t.Fatalf("error entries = %d, want 0", logger.count("error"))
	}
	if got := argString(logger.entries[0], "aggregateKey"); got != "test:agg-1" {
		t.Fatalf("aggregateKey = %q, want test:agg-1", got)
	}
	if got := argString(logger.entries[0], "version"); got != "1" {
		t.Fatalf("version = %q, want 1", got)
	}
}

func TestLoggingMiddlewareAppendFailed(t *testing.T) {
	logger := &recordingLogger{}
	d := LoggingMiddleware(logger, stubAggregateRegistry{})

	wrapped := d.AppendToStream(func(_ context.Context, _ eventstore.EventStoreID, _ golphin.AggregateID, _ eventstore.RawEventStreamVersion) error {
		return errors.New("boom")
	})
	if err := wrapped(context.Background(), "store-1", testID("agg-1"), eventstore.RawEventStreamVersion{Version: 1, TotalEvents: 1}); err == nil {
		t.Fatal("expected error")
	}

	if logger.count("error") != 1 {
		t.Fatalf("error entries = %d, want 1", logger.count("error"))
	}
	if got := argString(logger.entries[len(logger.entries)-1], "aggregateKey"); got != "test:agg-1" {
		t.Fatalf("aggregateKey = %q, want test:agg-1", got)
	}
}

// --- load ---

func TestLoggingMiddlewareLoadSuccess(t *testing.T) {
	logger := &recordingLogger{}
	d := LoggingMiddleware(logger, stubAggregateRegistry{})

	raws := []eventstore.RawEventStreamVersion{{TotalEvents: 2}, {TotalEvents: 1}}
	wrapped := d.LoadEventStream(func(_ context.Context, _ eventstore.EventStoreID, _ golphin.AggregateID) ([]eventstore.RawEventStreamVersion, error) {
		return raws, nil
	})
	if _, err := wrapped(context.Background(), "store-1", testID("agg-1")); err != nil {
		t.Fatalf("load: %v", err)
	}

	if logger.count("debug") != 2 {
		t.Fatalf("debug entries = %d, want 2", logger.count("debug"))
	}
	// events = sum of TotalEvents across raw versions.
	if got := argString(logger.entries[1], "aggregateKey"); got != "test:agg-1" {
		t.Fatalf("aggregateKey = %q, want test:agg-1", got)
	}
}

func TestLoggingMiddlewareLoadFailed(t *testing.T) {
	logger := &recordingLogger{}
	d := LoggingMiddleware(logger, stubAggregateRegistry{})

	wrapped := d.LoadEventStream(func(_ context.Context, _ eventstore.EventStoreID, _ golphin.AggregateID) ([]eventstore.RawEventStreamVersion, error) {
		return nil, errors.New("boom")
	})
	if _, err := wrapped(context.Background(), "store-1", testID("agg-1")); err == nil {
		t.Fatal("expected error")
	}

	if logger.count("error") != 1 {
		t.Fatalf("error entries = %d, want 1", logger.count("error"))
	}
}

// --- find latest ---

func TestLoggingMiddlewareFindLatestSuccess(t *testing.T) {
	logger := &recordingLogger{}
	d := LoggingMiddleware(logger, stubAggregateRegistry{})

	wrapped := d.FindLatestVersion(func(_ context.Context, _ eventstore.EventStoreID, _ golphin.AggregateID) (golphin.Version, error) {
		return 7, nil
	})
	if _, err := wrapped(context.Background(), "store-1", testID("agg-1")); err != nil {
		t.Fatalf("find latest: %v", err)
	}

	if logger.count("debug") != 2 {
		t.Fatalf("debug entries = %d, want 2", logger.count("debug"))
	}
	if got := argString(logger.entries[1], "version"); got != "7" {
		t.Fatalf("version = %q, want 7", got)
	}
}

func TestLoggingMiddlewareFindLatestFailed(t *testing.T) {
	logger := &recordingLogger{}
	d := LoggingMiddleware(logger, stubAggregateRegistry{})

	wrapped := d.FindLatestVersion(func(_ context.Context, _ eventstore.EventStoreID, _ golphin.AggregateID) (golphin.Version, error) {
		return 0, errors.New("boom")
	})
	if _, err := wrapped(context.Background(), "store-1", testID("agg-1")); err == nil {
		t.Fatal("expected error")
	}

	if logger.count("error") != 1 {
		t.Fatalf("error entries = %d, want 1", logger.count("error"))
	}
}

// --- decorator shape ---

func TestLoggingMiddlewareCoversEveryOperation(t *testing.T) {
	d := LoggingMiddleware(&recordingLogger{}, stubAggregateRegistry{})
	if d.AppendToStream == nil ||
		d.LoadEventStream == nil ||
		d.LoadEventStreamAfterVersion == nil ||
		d.LoadEventStreamUpToVersion == nil ||
		d.LoadEventStreamRange == nil ||
		d.FindLatestVersion == nil {
		t.Fatal("LoggingMiddleware must cover every event store operation")
	}
}
