package logging

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/snapshotbus"
)

type testAggregateID string

func (id testAggregateID) String() string        { return string(id) }
func (id testAggregateID) AggregateType() string { return "order" }

type testRoot struct{ id string }

func (r testRoot) ID() testAggregateID { return testAggregateID(r.id) }

type record struct {
	level string
	msg   string
}

type recordingLogger struct {
	records []record
}

func (l *recordingLogger) Debug(msg string, _ ...any) {
	l.records = append(l.records, record{"debug", msg})
}
func (l *recordingLogger) Info(msg string, _ ...any) {
	l.records = append(l.records, record{"info", msg})
}
func (l *recordingLogger) Warn(msg string, _ ...any) {
	l.records = append(l.records, record{"warn", msg})
}
func (l *recordingLogger) Error(msg string, _ ...any) {
	l.records = append(l.records, record{"error", msg})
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

func dispatchedSnapshot() snapshotbus.DispatchedSnapshot[testAggregateID, testRoot] {
	return snapshotbus.DispatchedSnapshot[testAggregateID, testRoot]{
		Snapshot:     golphin.AggregateSnapshot[testAggregateID, testRoot]{Root: testRoot{id: "o1"}, Version: 5, TakenOn: time.Now()},
		DispatchedOn: time.Now(),
		AggregateKey: golphin.AggregateKey{AggregateType: "order", AggregateID: "o1"},
	}
}

func TestLoggingSnapshotDispatcherSuccess(t *testing.T) {
	l := &recordingLogger{}
	mw := LoggingSnapshotDispatcherMiddleware[testAggregateID, testRoot](l)

	wrapped := mw(func(_ context.Context, _ snapshotbus.DispatchedSnapshot[testAggregateID, testRoot]) error {
		return nil
	})
	if err := wrapped(context.Background(), dispatchedSnapshot()); err != nil {
		t.Fatalf("dispatch: %v", err)
	}

	if len(l.records) != 2 {
		t.Fatalf("records = %d, want 2", len(l.records))
	}
	if l.records[0].msg != "dispatching snapshot" || l.records[1].msg != "snapshot dispatched" {
		t.Fatalf("msgs = %q, %q", l.records[0].msg, l.records[1].msg)
	}
}

func TestLoggingSnapshotDispatcherError(t *testing.T) {
	l := &recordingLogger{}
	mw := LoggingSnapshotDispatcherMiddleware[testAggregateID, testRoot](l)

	wrapped := mw(func(_ context.Context, _ snapshotbus.DispatchedSnapshot[testAggregateID, testRoot]) error {
		return errors.New("boom")
	})
	if err := wrapped(context.Background(), dispatchedSnapshot()); err == nil {
		t.Fatal("expected error")
	}

	if l.records[1].msg != "snapshot dispatch failed" || l.records[1].level != "error" {
		t.Fatalf("record = %+v, want error", l.records[1])
	}
}

func TestLoggingSnapshotHandlerSuccess(t *testing.T) {
	l := &recordingLogger{}
	mw := LoggingSnapshotHandlerMiddleware[testAggregateID, testRoot](l)

	wrapped := mw(func(_ context.Context, _ snapshotbus.HandledSnapshot[testAggregateID, testRoot]) error {
		return nil
	})
	if err := wrapped(context.Background(), dispatchedSnapshot().Handled()); err != nil {
		t.Fatalf("handle: %v", err)
	}

	if len(l.records) != 2 {
		t.Fatalf("records = %d, want 2", len(l.records))
	}
	if l.records[0].msg != "handling snapshot" || l.records[1].msg != "snapshot handled" {
		t.Fatalf("msgs = %q, %q", l.records[0].msg, l.records[1].msg)
	}
}

func TestLoggingSnapshotHandlerError(t *testing.T) {
	l := &recordingLogger{}
	mw := LoggingSnapshotHandlerMiddleware[testAggregateID, testRoot](l)

	wrapped := mw(func(_ context.Context, _ snapshotbus.HandledSnapshot[testAggregateID, testRoot]) error {
		return errors.New("boom")
	})
	if err := wrapped(context.Background(), dispatchedSnapshot().Handled()); err == nil {
		t.Fatal("expected error")
	}

	if l.records[1].msg != "snapshot handling failed" || l.records[1].level != "error" {
		t.Fatalf("record = %+v, want error", l.records[1])
	}
}
