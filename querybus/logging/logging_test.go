package logging

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin/querybus"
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

type testQuery struct {
	queryType string
}

func (q testQuery) QueryType() string { return q.queryType }

func newTestQuery() testQuery {
	return testQuery{queryType: "find_order"}
}

func dispatchedQuery() querybus.DispatchedQuery {
	return querybus.DispatchedQuery{
		Query:        newTestQuery(),
		DispatchedOn: time.Now(),
	}
}

func TestLoggingDispatcherMiddlewareSuccess(t *testing.T) {
	logger := &recordingLogger{}
	mw := LoggingDispatcherMiddleware(logger)

	called := false
	wrapped := mw(func(_ context.Context, _ querybus.DispatchedQuery) (any, error) {
		called = true
		return "result-42", nil
	})

	got, err := wrapped(context.Background(), dispatchedQuery())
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
	if logger.entries[0] != "dispatching query" || logger.entries[1] != "query dispatched" {
		t.Fatalf("log entries = %v", logger.entries)
	}
}

func TestLoggingDispatcherMiddlewareError(t *testing.T) {
	logger := &recordingLogger{}
	mw := LoggingDispatcherMiddleware(logger)

	wrapped := mw(func(_ context.Context, _ querybus.DispatchedQuery) (any, error) {
		return nil, errors.New("boom")
	})

	if _, err := wrapped(context.Background(), dispatchedQuery()); err == nil {
		t.Fatal("expected error to propagate")
	}
	if len(logger.entries) != 2 {
		t.Fatalf("log entries = %d, want 2", len(logger.entries))
	}
	if logger.entries[0] != "dispatching query" || logger.entries[1] != "query dispatch failed" {
		t.Fatalf("log entries = %v", logger.entries)
	}
}

func TestLoggingHandlerMiddlewareSuccess(t *testing.T) {
	logger := &recordingLogger{}
	mw := LoggingHandlerMiddleware(logger)

	wrapped := mw(func(_ context.Context, _ querybus.HandledQuery) (any, error) {
		return "handled", nil
	})

	handled := querybus.HandledQuery{
		Dispatched: dispatchedQuery(),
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
	if logger.entries[0] != "handling query" || logger.entries[1] != "query handled" {
		t.Fatalf("log entries = %v", logger.entries)
	}
}

func TestLoggingHandlerMiddlewareError(t *testing.T) {
	logger := &recordingLogger{}
	mw := LoggingHandlerMiddleware(logger)

	wrapped := mw(func(_ context.Context, _ querybus.HandledQuery) (any, error) {
		return nil, errors.New("boom")
	})

	handled := querybus.HandledQuery{
		Dispatched: dispatchedQuery(),
		HandledOn:  time.Now(),
	}
	if _, err := wrapped(context.Background(), handled); err == nil {
		t.Fatal("expected error to propagate")
	}
	if len(logger.entries) != 2 {
		t.Fatalf("log entries = %d, want 2", len(logger.entries))
	}
	if logger.entries[0] != "handling query" || logger.entries[1] != "query handling failed" {
		t.Fatalf("log entries = %v", logger.entries)
	}
}
