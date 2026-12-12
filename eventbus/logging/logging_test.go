package logging

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventbus"
)

type recordingLogger struct {
	entries []string
}

func (l *recordingLogger) Debug(msg string, _ ...any) { l.entries = append(l.entries, msg) }
func (l *recordingLogger) Info(msg string, _ ...any)  { l.entries = append(l.entries, msg) }
func (l *recordingLogger) Warn(msg string, _ ...any)  { l.entries = append(l.entries, msg) }
func (l *recordingLogger) Error(msg string, _ ...any) { l.entries = append(l.entries, msg) }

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

type testAggregateID string

func (id testAggregateID) String() string        { return string(id) }
func (id testAggregateID) AggregateType() string { return "order" }

type testEvent struct {
	aggregateID golphin.AggregateID
	eventID     golphin.EventID
	eventType   string
	occurredOn  time.Time
	metadata    map[string]string
}

func (e testEvent) AggregateID() golphin.AggregateID { return e.aggregateID }
func (e testEvent) EventID() golphin.EventID         { return e.eventID }
func (e testEvent) EventType() string                { return e.eventType }
func (e testEvent) OccurredOn() time.Time            { return e.occurredOn }
func (e testEvent) Metadata() map[string]string      { return e.metadata }

func newTestEvent() testEvent {
	return testEvent{
		aggregateID: testAggregateID("1"),
		eventID:     golphin.NewEventID(),
		eventType:   "order_created",
		occurredOn:  time.Now(),
		metadata:    map[string]string{},
	}
}

func dispatchedEvent() eventbus.DispatchedEvent {
	return eventbus.DispatchedEvent{
		Event:        newTestEvent(),
		DispatchedOn: time.Now(),
		AggregateKey: golphin.AggregateKey{AggregateType: "order", AggregateID: "1"},
	}
}

func TestLoggingDispatcherMiddlewareSuccess(t *testing.T) {
	logger := &recordingLogger{}
	mw := LoggingDispatcherMiddleware(logger)

	called := false
	wrapped := mw(func(_ context.Context, _ eventbus.DispatchedEvent) error {
		called = true
		return nil
	})

	if err := wrapped(context.Background(), dispatchedEvent()); err != nil {
		t.Fatalf("wrapped dispatch: %v", err)
	}
	if !called {
		t.Fatal("next must be called")
	}
	if len(logger.entries) != 2 {
		t.Fatalf("log entries = %d, want 2", len(logger.entries))
	}
	if logger.entries[0] != "dispatching event" || logger.entries[1] != "event dispatched" {
		t.Fatalf("log entries = %v", logger.entries)
	}
}

func TestLoggingDispatcherMiddlewareError(t *testing.T) {
	logger := &recordingLogger{}
	mw := LoggingDispatcherMiddleware(logger)

	wrapped := mw(func(_ context.Context, _ eventbus.DispatchedEvent) error {
		return errors.New("boom")
	})

	if err := wrapped(context.Background(), dispatchedEvent()); err == nil {
		t.Fatal("expected error to propagate")
	}
	if len(logger.entries) != 2 {
		t.Fatalf("log entries = %d, want 2", len(logger.entries))
	}
	if logger.entries[0] != "dispatching event" || logger.entries[1] != "event dispatch failed" {
		t.Fatalf("log entries = %v", logger.entries)
	}
}

func TestLoggingHandlerMiddlewareSuccess(t *testing.T) {
	logger := &recordingLogger{}
	mw := LoggingHandlerMiddleware(logger)

	wrapped := mw(func(_ context.Context, _ eventbus.HandledEvent) error {
		return nil
	})

	handled := eventbus.HandledEvent{
		Dispatched: dispatchedEvent(),
		HandledOn:  time.Now(),
	}
	if err := wrapped(context.Background(), handled); err != nil {
		t.Fatalf("wrapped handle: %v", err)
	}
	if len(logger.entries) != 2 {
		t.Fatalf("log entries = %d, want 2", len(logger.entries))
	}
	if logger.entries[0] != "handling event" || logger.entries[1] != "event handled" {
		t.Fatalf("log entries = %v", logger.entries)
	}
}

func TestLoggingHandlerMiddlewareError(t *testing.T) {
	logger := &recordingLogger{}
	mw := LoggingHandlerMiddleware(logger)

	wrapped := mw(func(_ context.Context, _ eventbus.HandledEvent) error {
		return errors.New("boom")
	})

	handled := eventbus.HandledEvent{
		Dispatched: dispatchedEvent(),
		HandledOn:  time.Now(),
	}
	if err := wrapped(context.Background(), handled); err == nil {
		t.Fatal("expected error to propagate")
	}
	if len(logger.entries) != 2 {
		t.Fatalf("log entries = %d, want 2", len(logger.entries))
	}
	if logger.entries[0] != "handling event" || logger.entries[1] != "event handling failed" {
		t.Fatalf("log entries = %v", logger.entries)
	}
}
