package logging

import (
	"context"
	"errors"
	"testing"

	"github.com/gustavogitzel/golphin"
)

type testID string

func (id testID) String() string { return string(id) }

type stubAggregateRegistry struct{}

func (stubAggregateRegistry) FindByAggregateID(id golphin.AggregateID) (golphin.AggregateMetadata, error) {
	return golphin.AggregateMetadata{Name: "test"}, nil
}

type record struct {
	msg  string
	args []any
}

type recordingLogger struct {
	debugs []record
}

func (l *recordingLogger) Debug(msg string, args ...any) {
	l.debugs = append(l.debugs, record{msg, args})
}
func (l *recordingLogger) Info(string, ...any)  {}
func (l *recordingLogger) Warn(string, ...any)  {}
func (l *recordingLogger) Error(string, ...any) {}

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

func argValue(args []any, key string) string {
	for i := 0; i+1 < len(args); i += 2 {
		if args[i] == key {
			return args[i+1].(string)
		}
	}
	return ""
}

func TestLoggingMiddlewareCheck(t *testing.T) {
	l := &recordingLogger{}
	d := LoggingMiddleware(l, stubAggregateRegistry{})

	check := d.CheckSnapshot(func(ctx context.Context, id golphin.AggregateID) (golphin.VersionRange, error) {
		return golphin.NewVersionRange(1, 3), nil
	})

	versionRange, err := check(context.Background(), testID("o1"))
	if err != nil {
		t.Fatalf("check: %v", err)
	}
	if versionRange.End() != 3 {
		t.Fatalf("range end = %d, want 3", versionRange.End())
	}

	if len(l.debugs) != 2 {
		t.Fatalf("debug logs = %d, want 2", len(l.debugs))
	}
	if l.debugs[0].msg != "checking snapshot version range" {
		t.Fatalf("first debug = %q", l.debugs[0].msg)
	}
	if got := argValue(l.debugs[0].args, "aggregateKey"); got != "test:o1" {
		t.Fatalf("aggregateKey = %q, want test:o1", got)
	}
	if l.debugs[1].msg != "snapshot version range checked" {
		t.Fatalf("second debug = %q", l.debugs[1].msg)
	}
	if got := argValue(l.debugs[1].args, "aggregateKey"); got != "test:o1" {
		t.Fatalf("aggregateKey = %q, want test:o1", got)
	}
}

func TestLoggingMiddlewareTake(t *testing.T) {
	l := &recordingLogger{}
	d := LoggingMiddleware(l, stubAggregateRegistry{})

	take := d.TakeSnapshot(func(ctx context.Context, id golphin.AggregateID) error { return nil })
	if err := take(context.Background(), testID("o1")); err != nil {
		t.Fatalf("take: %v", err)
	}

	if len(l.debugs) != 2 {
		t.Fatalf("debug logs = %d, want 2", len(l.debugs))
	}
	if l.debugs[0].msg != "taking snapshot" {
		t.Fatalf("first debug = %q", l.debugs[0].msg)
	}
	if l.debugs[1].msg != "snapshot taken" {
		t.Fatalf("second debug = %q", l.debugs[1].msg)
	}
}

func TestLoggingMiddlewareCheckError(t *testing.T) {
	l := &recordingLogger{}
	d := LoggingMiddleware(l, stubAggregateRegistry{})

	check := d.CheckSnapshot(func(ctx context.Context, id golphin.AggregateID) (golphin.VersionRange, error) {
		return golphin.VersionRange{}, errors.New("boom")
	})

	if _, err := check(context.Background(), testID("o1")); err == nil {
		t.Fatal("expected error")
	}
	if len(l.debugs) != 1 {
		t.Fatalf("debug logs = %d, want 1 (no success log on failure)", len(l.debugs))
	}
}

func TestLoggingMiddlewareTakeError(t *testing.T) {
	l := &recordingLogger{}
	d := LoggingMiddleware(l, stubAggregateRegistry{})

	take := d.TakeSnapshot(func(ctx context.Context, id golphin.AggregateID) error { return errors.New("boom") })
	if err := take(context.Background(), testID("o1")); err == nil {
		t.Fatal("expected error")
	}
	if len(l.debugs) != 1 {
		t.Fatalf("debug logs = %d, want 1 (no success log on failure)", len(l.debugs))
	}
}
