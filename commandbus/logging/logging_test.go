package logging

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/commandbus"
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

type testCommand struct {
	aggregateID golphin.AggregateID
	commandID   commandbus.CommandID
	commandType string
	createdOn   time.Time
	metadata    map[string]string
}

func (c testCommand) AggregateID() golphin.AggregateID { return c.aggregateID }
func (c testCommand) CommandID() commandbus.CommandID  { return c.commandID }
func (c testCommand) CommandType() string              { return c.commandType }
func (c testCommand) CreatedOn() time.Time             { return c.createdOn }
func (c testCommand) Metadata() map[string]string      { return c.metadata }

func newTestCommand() testCommand {
	return testCommand{
		aggregateID: testAggregateID("1"),
		commandID:   commandbus.NewCommandID(),
		commandType: "create_order",
		createdOn:   time.Now(),
		metadata:    map[string]string{},
	}
}

func dispatchedCommand() commandbus.DispatchedCommand {
	return commandbus.DispatchedCommand{
		Command:           newTestCommand(),
		DispatchedOn:      time.Now(),
		AggregateMetadata: golphin.AggregateMetadata{Name: "order"},
	}
}

func TestLoggingDispatcherMiddlewareSuccess(t *testing.T) {
	logger := &recordingLogger{}
	mw := LoggingDispatcherMiddleware(logger)

	called := false
	wrapped := mw(func(_ context.Context, _ commandbus.DispatchedCommand) (any, error) {
		called = true
		return "result-42", nil
	})

	got, err := wrapped(context.Background(), dispatchedCommand())
	if err != nil {
		t.Fatalf("wrapped dispatch: %v", err)
	}
	if !called {
		t.Fatal("next must be called")
	}
	if got != "result-42" {
		t.Fatalf("result = %v, want result-42", got)
	}
	if len(logger.entries) != 2 {
		t.Fatalf("log entries = %d, want 2", len(logger.entries))
	}
	if logger.entries[0] != "dispatching command" || logger.entries[1] != "command dispatched" {
		t.Fatalf("log entries = %v", logger.entries)
	}
}

func TestLoggingDispatcherMiddlewareError(t *testing.T) {
	logger := &recordingLogger{}
	mw := LoggingDispatcherMiddleware(logger)

	wrapped := mw(func(_ context.Context, _ commandbus.DispatchedCommand) (any, error) {
		return nil, errors.New("boom")
	})

	if _, err := wrapped(context.Background(), dispatchedCommand()); err == nil {
		t.Fatal("expected error to propagate")
	}
	if len(logger.entries) != 2 {
		t.Fatalf("log entries = %d, want 2", len(logger.entries))
	}
	if logger.entries[0] != "dispatching command" || logger.entries[1] != "command dispatch failed" {
		t.Fatalf("log entries = %v", logger.entries)
	}
}

func TestLoggingHandlerMiddlewareSuccess(t *testing.T) {
	logger := &recordingLogger{}
	mw := LoggingHandlerMiddleware(logger)

	wrapped := mw(func(_ context.Context, _ commandbus.HandledCommand) (any, error) {
		return "handled", nil
	})

	handled := commandbus.HandledCommand{
		Dispatched: dispatchedCommand(),
		HandledOn:  time.Now(),
	}
	got, err := wrapped(context.Background(), handled)
	if err != nil {
		t.Fatalf("wrapped handle: %v", err)
	}
	if got != "handled" {
		t.Fatalf("result = %v, want handled", got)
	}
	if len(logger.entries) != 2 {
		t.Fatalf("log entries = %d, want 2", len(logger.entries))
	}
	if logger.entries[0] != "handling command" || logger.entries[1] != "command handled" {
		t.Fatalf("log entries = %v", logger.entries)
	}
}

func TestLoggingHandlerMiddlewareError(t *testing.T) {
	logger := &recordingLogger{}
	mw := LoggingHandlerMiddleware(logger)

	wrapped := mw(func(_ context.Context, _ commandbus.HandledCommand) (any, error) {
		return nil, errors.New("boom")
	})

	handled := commandbus.HandledCommand{
		Dispatched: dispatchedCommand(),
		HandledOn:  time.Now(),
	}
	if _, err := wrapped(context.Background(), handled); err == nil {
		t.Fatal("expected error to propagate")
	}
	if len(logger.entries) != 2 {
		t.Fatalf("log entries = %d, want 2", len(logger.entries))
	}
	if logger.entries[0] != "handling command" || logger.entries[1] != "command handling failed" {
		t.Fatalf("log entries = %v", logger.entries)
	}
}
