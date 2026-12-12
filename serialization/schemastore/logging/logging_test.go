package logging

import (
	"context"
	"errors"
	"testing"

	"github.com/gustavogitzel/golphin/serialization"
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

func schemaKey() serialization.SchemaKey {
	return serialization.SchemaKey{
		Encoding:      serialization.JSON,
		Provider:      serialization.JACKSON,
		SchemaType:    "event",
		SchemaVersion: "1",
	}
}

func TestLoggingRegisterMiddlewareSuccess(t *testing.T) {
	logger := &recordingLogger{}
	wrapped := LoggingRegisterMiddleware(logger)(func(_ context.Context, _ serialization.SchemaKey, _ serialization.SchemaDefinition, _ serialization.SchemaCompatibilityMode) error {
		return nil
	})

	if err := wrapped(context.Background(), schemaKey(), "def", serialization.BackwardTransitive); err != nil {
		t.Fatalf("register: %v", err)
	}

	if len(logger.entries) != 2 ||
		logger.entries[0] != "registering schema" ||
		logger.entries[1] != "schema registered" {
		t.Fatalf("entries = %v", logger.entries)
	}
}

func TestLoggingRegisterMiddlewareError(t *testing.T) {
	logger := &recordingLogger{}
	wrapped := LoggingRegisterMiddleware(logger)(func(_ context.Context, _ serialization.SchemaKey, _ serialization.SchemaDefinition, _ serialization.SchemaCompatibilityMode) error {
		return errors.New("boom")
	})

	if err := wrapped(context.Background(), schemaKey(), "def", serialization.BackwardTransitive); err == nil {
		t.Fatal("expected error to propagate")
	}

	if len(logger.entries) != 2 ||
		logger.entries[0] != "registering schema" ||
		logger.entries[1] != "failed to register schema" {
		t.Fatalf("entries = %v", logger.entries)
	}
}

func TestLoggingGetMiddlewareSuccess(t *testing.T) {
	logger := &recordingLogger{}
	wrapped := LoggingGetMiddleware(logger)(func(_ context.Context, _ serialization.SchemaKey) (serialization.SchemaDefinition, error) {
		return "def", nil
	})

	if _, err := wrapped(context.Background(), schemaKey()); err != nil {
		t.Fatalf("get: %v", err)
	}

	if len(logger.entries) != 2 ||
		logger.entries[0] != "getting schema" ||
		logger.entries[1] != "schema retrieved" {
		t.Fatalf("entries = %v", logger.entries)
	}
}

func TestLoggingGetMiddlewareError(t *testing.T) {
	logger := &recordingLogger{}
	wrapped := LoggingGetMiddleware(logger)(func(_ context.Context, _ serialization.SchemaKey) (serialization.SchemaDefinition, error) {
		return "", errors.New("boom")
	})

	if _, err := wrapped(context.Background(), schemaKey()); err == nil {
		t.Fatal("expected error to propagate")
	}

	if len(logger.entries) != 2 ||
		logger.entries[0] != "getting schema" ||
		logger.entries[1] != "failed to get schema" {
		t.Fatalf("entries = %v", logger.entries)
	}
}
