package zap

import (
	"testing"

	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func TestNewNilUsesNop(t *testing.T) {
	l := New(nil)
	if l == nil {
		t.Fatal("New(nil) must not return nil")
	}
	// Must not panic on any level.
	l.Debug("debug")
	l.Info("info")
	l.Warn("warn")
	l.Error("error")
}

func TestDebugLogsWithStructuredArgs(t *testing.T) {
	core, observed := observer.New(zap.DebugLevel)
	logger := NewSugared(zap.New(core).Sugar())

	logger.Debug("dispatching query", "query", "find_order")

	if observed.Len() != 1 {
		t.Fatalf("log entries = %d, want 1", observed.Len())
	}
	entry := observed.All()[0]
	if entry.Message != "dispatching query" {
		t.Fatalf("message = %q, want dispatching query", entry.Message)
	}
	fields := entry.ContextMap()
	if fields["query"] != "find_order" {
		t.Fatalf("structured field query = %v, want find_order", fields["query"])
	}
}

func TestErrorLogsAtErrorLevel(t *testing.T) {
	core, observed := observer.New(zap.ErrorLevel)
	logger := NewSugared(zap.New(core).Sugar())

	logger.Error("boom", "error", "failed")

	if observed.Len() != 1 {
		t.Fatalf("log entries = %d, want 1", observed.Len())
	}
	if observed.All()[0].Level != zap.ErrorLevel {
		t.Fatalf("level = %v, want ErrorLevel", observed.All()[0].Level)
	}
}
