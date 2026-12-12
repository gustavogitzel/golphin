package golphin

import (
	"errors"
	"fmt"
	"testing"
)

func TestErrorsIsAndAs(t *testing.T) {
	wrapped := fmt.Errorf("append stream: %w", ErrAggregateIDMismatch)
	if !errors.Is(wrapped, ErrAggregateIDMismatch) {
		t.Fatal("wrapped sentinel must match via errors.Is")
	}

	var inv InvalidVersionError
	if !errors.As(error(InvalidVersionError{Version: -1}), &inv) {
		t.Fatal("InvalidVersionError must match via errors.As")
	}
	if inv.Version != -1 {
		t.Fatalf("InvalidVersionError.Version = %d, want -1", inv.Version)
	}

	var key InvalidAggregateKeyError
	if !errors.As(error(InvalidAggregateKeyError{Key: "x"}), &key) {
		t.Fatal("InvalidAggregateKeyError must match via errors.As")
	}
}

func TestErrorMessages(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want string
	}{
		{"invalid version", InvalidVersionError{Version: -1}, "invalid version: -1 (cannot be negative)"},
		{"invalid key", InvalidAggregateKeyError{Key: "x"}, `invalid aggregate key: "x"`},
		{"not found", AggregateMetadataNotFoundError{Name: "order"}, `aggregate metadata not found for "order"`},
		{"invalid name", InvalidNameError{Name: "Order"}, `aggregate metadata name "Order" must match [a-z0-9_]+`},
		{"duplicate", DuplicateNameError{Name: "order"}, `aggregate metadata name "order" is already registered`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.err.Error(); got != tt.want {
				t.Fatalf("Error() = %q, want %q", got, tt.want)
			}
		})
	}
}
