package logging

import (
	"bytes"
	"log"
	"log/slog"
	"testing"
)

// Compile-time check: *slog.Logger satisfies Logger directly.
var _ Logger = slog.Default()

func TestStdLogger(t *testing.T) {
	var buf bytes.Buffer
	l := NewStdLogger(log.New(&buf, "", 0))

	l.Debug("dispatching command", "command", "create_order", "commandId", "id-1")

	got := buf.String()
	want := "DEBUG dispatching command command=create_order commandId=id-1\n"
	if got != want {
		t.Fatalf("StdLogger output = %q, want %q", got, want)
	}
}
