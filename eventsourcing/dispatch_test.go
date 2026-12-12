package eventsourcing

import (
	"testing"
	"time"

	"github.com/gustavogitzel/golphin"
)

// mutableTestEvent implements golphin.MutableMetadataEvent for the
// CommandEventStreamMetadata test.
type mutableTestEvent struct {
	aggregateID testID
	eventID     golphin.EventID
	occurredOn  time.Time
	metadata    map[string]string
}

func (e mutableTestEvent) AggregateID() golphin.AggregateID { return e.aggregateID }
func (e mutableTestEvent) EventID() golphin.EventID         { return e.eventID }
func (e mutableTestEvent) OccurredOn() time.Time            { return e.occurredOn }
func (e mutableTestEvent) Metadata() map[string]string      { return e.metadata }

func (e mutableTestEvent) AppendMetadata(key, value string) mutableTestEvent {
	out := make(map[string]string, len(e.metadata)+1)
	for k, v := range e.metadata {
		out[k] = v
	}
	out[key] = value
	e.metadata = out
	return e
}

func TestCommandEventStreamMetadataAppends(t *testing.T) {
	event := mutableTestEvent{aggregateID: testID("1"), eventID: golphin.NewEventID(), occurredOn: time.Now()}
	esv := golphin.EventStreamVersion[testID, mutableTestEvent]{
		AggregateID: testID("1"),
		Version:     golphin.StartVersion,
		Events:      []mutableTestEvent{event},
	}

	m := CommandEventStreamMetadata[testID, mutableTestEvent]{
		CommandID:     "cmd-1",
		CommandType:   "pay_order",
		CorrelationID: "corr-1",
		TriggerUserID: "user-1",
		TraceID:       "trace-abc",
		SpanID:        "span-def",
	}
	tagged := m.AppendMetadata(esv)

	got := tagged.Events[0].Metadata()
	if got["generated_by_command_id"] != "cmd-1" {
		t.Fatalf("metadata[generated_by_command_id] = %q, want cmd-1", got["generated_by_command_id"])
	}
	if got["generated_by_command_type"] != "pay_order" {
		t.Fatalf("metadata[generated_by_command_type] = %q, want pay_order", got["generated_by_command_type"])
	}
	if got[golphin.CausationIDKey] != "cmd-1" {
		t.Fatalf("metadata[causation_id] = %q, want cmd-1", got[golphin.CausationIDKey])
	}
	if got[golphin.CorrelationIDKey] != "corr-1" {
		t.Fatalf("metadata[correlation_id] = %q, want corr-1", got[golphin.CorrelationIDKey])
	}
	if got[golphin.TriggerUserIDKey] != "user-1" {
		t.Fatalf("metadata[trigger_user_id] = %q, want user-1", got[golphin.TriggerUserIDKey])
	}
	if got[golphin.TraceIDKey] != "trace-abc" {
		t.Fatalf("metadata[trace_id] = %q, want trace-abc", got[golphin.TraceIDKey])
	}
	if got[golphin.SpanIDKey] != "span-def" {
		t.Fatalf("metadata[span_id] = %q, want span-def", got[golphin.SpanIDKey])
	}

	// The original event is untouched.
	if len(event.Metadata()) != 0 {
		t.Fatalf("original metadata = %v, want empty", event.Metadata())
	}
}

func TestCommandEventStreamMetadataSkipsEmptyCorrelation(t *testing.T) {
	event := mutableTestEvent{aggregateID: testID("1"), eventID: golphin.NewEventID(), occurredOn: time.Now()}
	esv := golphin.EventStreamVersion[testID, mutableTestEvent]{
		AggregateID: testID("1"),
		Version:     golphin.StartVersion,
		Events:      []mutableTestEvent{event},
	}

	m := CommandEventStreamMetadata[testID, mutableTestEvent]{CommandID: "cmd-1", CommandType: "pay_order"}
	tagged := m.AppendMetadata(esv)

	got := tagged.Events[0].Metadata()
	if _, present := got[golphin.CorrelationIDKey]; present {
		t.Fatalf("metadata must not carry correlation_id when absent, got %q", got[golphin.CorrelationIDKey])
	}
	if _, present := got[golphin.TriggerUserIDKey]; present {
		t.Fatalf("metadata must not carry trigger_user_id when absent, got %q", got[golphin.TriggerUserIDKey])
	}
	if _, present := got[golphin.TraceIDKey]; present {
		t.Fatalf("metadata must not carry trace_id when absent, got %q", got[golphin.TraceIDKey])
	}
	if _, present := got[golphin.SpanIDKey]; present {
		t.Fatalf("metadata must not carry span_id when absent, got %q", got[golphin.SpanIDKey])
	}
	if got[golphin.CausationIDKey] != "cmd-1" {
		t.Fatalf("metadata[causation_id] = %q, want cmd-1", got[golphin.CausationIDKey])
	}
}
