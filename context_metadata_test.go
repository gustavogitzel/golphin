package golphin

import (
	"context"
	"testing"
	"time"
)

func TestCorrelationIDContextRoundTrip(t *testing.T) {
	ctx := context.Background()
	if _, ok := CorrelationIDFrom(ctx); ok {
		t.Fatal("empty context must not carry a correlation id")
	}

	ctx = WithCorrelationID(ctx, "corr-123")
	id, ok := CorrelationIDFrom(ctx)
	if !ok {
		t.Fatal("WithCorrelationID must store the id")
	}
	if id != "corr-123" {
		t.Fatalf("CorrelationIDFrom = %q, want corr-123", id)
	}
}

func TestCorrelationIDContextDoesNotLeakAcrossValues(t *testing.T) {
	ctx := WithCorrelationID(context.Background(), "corr-1")
	other := WithCorrelationID(context.Background(), "corr-2")

	id, _ := CorrelationIDFrom(ctx)
	if id != "corr-1" {
		t.Fatalf("correlation id leaked: got %q, want corr-1", id)
	}
	id, _ = CorrelationIDFrom(other)
	if id != "corr-2" {
		t.Fatalf("correlation id leaked: got %q, want corr-2", id)
	}
}

func TestTriggerUserIDContextRoundTrip(t *testing.T) {
	ctx := context.Background()
	if _, ok := TriggerUserIDFrom(ctx); ok {
		t.Fatal("empty context must not carry a trigger user id")
	}

	ctx = WithTriggerUserID(ctx, "user-123")
	id, ok := TriggerUserIDFrom(ctx)
	if !ok {
		t.Fatal("WithTriggerUserID must store the id")
	}
	if id != "user-123" {
		t.Fatalf("TriggerUserIDFrom = %q, want user-123", id)
	}
}

func TestCorrelationIDFromMetadata(t *testing.T) {
	if got := CorrelationIDFromMetadata(nil); got != "" {
		t.Fatalf("nil metadata correlation = %q, want empty", got)
	}
	m := map[string]string{CorrelationIDKey: "corr-9", CausationIDKey: "cause-9", TriggerUserIDKey: "user-9"}
	if got := CorrelationIDFromMetadata(m); got != "corr-9" {
		t.Fatalf("correlation = %q, want corr-9", got)
	}
	if got := CausationIDFromMetadata(m); got != "cause-9" {
		t.Fatalf("causation = %q, want cause-9", got)
	}
	if got := TriggerUserIDFromMetadata(m); got != "user-9" {
		t.Fatalf("trigger user = %q, want user-9", got)
	}
}

// mutableMetadataEvent implements MutableMetadataEvent for the
// PropagateCausation test.
type mutableMetadataEvent struct {
	eventID  EventID
	metadata map[string]string
}

func (e mutableMetadataEvent) AggregateID() AggregateID { return testID("1") }
func (e mutableMetadataEvent) EventID() EventID         { return e.eventID }
func (e mutableMetadataEvent) OccurredOn() time.Time    { return time.Time{} }
func (e mutableMetadataEvent) Metadata() map[string]string {
	return e.metadata
}

func (e mutableMetadataEvent) AppendMetadata(key, value string) mutableMetadataEvent {
	out := make(map[string]string, len(e.metadata)+1)
	for k, v := range e.metadata {
		out[k] = v
	}
	out[key] = value
	e.metadata = out
	return e
}

func TestPropagateCausation(t *testing.T) {
	from := mutableMetadataEvent{
		eventID:  EventID("evt-1"),
		metadata: map[string]string{CorrelationIDKey: "corr-1", TriggerUserIDKey: "user-1"},
	}
	to := mutableMetadataEvent{eventID: EventID("evt-2")}

	got := PropagateCausation(from, to)

	if got.Metadata()[CausationIDKey] != "evt-1" {
		t.Fatalf("causation_id = %q, want evt-1", got.Metadata()[CausationIDKey])
	}
	if got.Metadata()[CorrelationIDKey] != "corr-1" {
		t.Fatalf("correlation_id = %q, want corr-1", got.Metadata()[CorrelationIDKey])
	}
	if got.Metadata()[TriggerUserIDKey] != "user-1" {
		t.Fatalf("trigger_user_id = %q, want user-1", got.Metadata()[TriggerUserIDKey])
	}
	// The source is untouched.
	if _, present := from.Metadata()[CausationIDKey]; present {
		t.Fatalf("source must not be mutated, got %v", from.Metadata())
	}
}

func TestPropagateCausationWithoutCorrelation(t *testing.T) {
	from := mutableMetadataEvent{eventID: EventID("evt-1")}
	to := mutableMetadataEvent{eventID: EventID("evt-2")}

	got := PropagateCausation(from, to)

	if got.Metadata()[CausationIDKey] != "evt-1" {
		t.Fatalf("causation_id = %q, want evt-1", got.Metadata()[CausationIDKey])
	}
	if _, present := got.Metadata()[CorrelationIDKey]; present {
		t.Fatalf("correlation_id must be absent, got %q", got.Metadata()[CorrelationIDKey])
	}
}

func TestCausalCauseContextRoundTrip(t *testing.T) {
	ctx := context.Background()
	if _, _, _, ok := CausalCauseFrom(ctx); ok {
		t.Fatal("empty context must not carry a causal cause")
	}

	ctx = WithCausalCause(ctx, "corr-1", "cause-1", "user-1")
	corr, cause, user, ok := CausalCauseFrom(ctx)
	if !ok {
		t.Fatal("WithCausalCause must store the cause")
	}
	if corr != "corr-1" || cause != "cause-1" || user != "user-1" {
		t.Fatalf("causal cause = (%q, %q, %q), want (corr-1, cause-1, user-1)", corr, cause, user)
	}
}

func TestCausalCauseFromEvent(t *testing.T) {
	e := mutableMetadataEvent{
		eventID:  EventID("evt-1"),
		metadata: map[string]string{CorrelationIDKey: "corr-1", TriggerUserIDKey: "user-1"},
	}
	corr, cause, user := CausalCauseFromEvent(e)
	if corr != "corr-1" {
		t.Fatalf("correlation = %q, want corr-1", corr)
	}
	if cause != "evt-1" {
		t.Fatalf("causation = %q, want evt-1", cause)
	}
	if user != "user-1" {
		t.Fatalf("trigger user = %q, want user-1", user)
	}
}

func TestAppendMetadata(t *testing.T) {
	e := mutableMetadataEvent{eventID: EventID("evt-1"), metadata: map[string]string{}}
	tagged := AppendMetadata(e, CorrelationIDKey, "corr-1")
	if got := tagged.Metadata()[CorrelationIDKey]; got != "corr-1" {
		t.Fatalf("correlation_id = %q, want corr-1", got)
	}
	if _, present := e.Metadata()[CorrelationIDKey]; present {
		t.Fatalf("source must not be mutated, got %v", e.Metadata())
	}
}

func TestAppendMetadataNonMutable(t *testing.T) {
	e := newTestEvent(testID("1"))
	got := AppendMetadata(e, CorrelationIDKey, "corr-1")
	if _, present := got.Metadata()[CorrelationIDKey]; present {
		t.Fatalf("non-mutable event must not be tagged, got %v", got.Metadata())
	}
}
