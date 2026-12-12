package eventsourcing

import "github.com/gustavogitzel/golphin"

// DispatcherBehavior decides when the command's events are dispatched.
type DispatcherBehavior int

const (
	// AfterHandleCommand dispatches the events right after the command is
	// handled, before the changes are collected (persisted). Used for async
	// persistence, where a downstream internalizer persists the stream.
	AfterHandleCommand DispatcherBehavior = iota
	// AfterCollectChanges dispatches the events after the changes are collected
	// (persisted). Used for sync persistence.
	AfterCollectChanges
)

// EventDispatchTarget selects which buses receive the command's events.
type EventDispatchTarget int

const (
	// EventStreamBus dispatches the event stream version (consumed by the
	// internalizer and snapshot deployments).
	EventStreamBus EventDispatchTarget = 1 << iota
	// EventBus dispatches each event individually.
	EventBus
)

// AllDispatchTargets dispatches to both the event stream bus and the event bus.
const AllDispatchTargets = EventStreamBus | EventBus

// command metadata keys.
const (
	generatedByCommandIDKey   = "generated_by_command_id"
	generatedByCommandTypeKey = "generated_by_command_type"
)

// CommandEventStreamMetadata marks the events of a stream with the command that
// produced them: the causal chain (correlation_id / causation_id /
// trigger_user_id), the technical trace path (trace_id / span_id), plus the
// legacy generated_by_* keys. causation_id == CommandID (the immediate parent).
type CommandEventStreamMetadata[ID golphin.AggregateID, E golphin.Event] struct {
	CommandID     string
	CommandType   string
	CorrelationID string
	TriggerUserID string
	TraceID       string
	SpanID        string
}

// AppendMetadata returns a copy of the stream with every event tagged with the
// command metadata (immutably, via golphin.MutableMetadataEvent).
func (m CommandEventStreamMetadata[ID, E]) AppendMetadata(esv golphin.EventStreamVersion[ID, E]) golphin.EventStreamVersion[ID, E] {
	out := esv
	out.Events = make([]E, len(esv.Events))
	for i, event := range esv.Events {
		out.Events[i] = appendCommandMetadata(event, m)
	}
	return out
}

func appendCommandMetadata[ID golphin.AggregateID, E golphin.Event](event E, m CommandEventStreamMetadata[ID, E]) E {
	tagged := event
	pairs := []struct{ key, value string }{
		{generatedByCommandIDKey, m.CommandID},
		{generatedByCommandTypeKey, m.CommandType},
		{golphin.CausationIDKey, m.CommandID},
	}
	if m.CorrelationID != "" {
		pairs = append(pairs, struct{ key, value string }{golphin.CorrelationIDKey, m.CorrelationID})
	}
	if m.TriggerUserID != "" {
		pairs = append(pairs, struct{ key, value string }{golphin.TriggerUserIDKey, m.TriggerUserID})
	}
	if m.TraceID != "" {
		pairs = append(pairs, struct{ key, value string }{golphin.TraceIDKey, m.TraceID})
	}
	if m.SpanID != "" {
		pairs = append(pairs, struct{ key, value string }{golphin.SpanIDKey, m.SpanID})
	}
	for _, p := range pairs {
		if mutable, ok := any(tagged).(golphin.MutableMetadataEvent[E]); ok {
			tagged = mutable.AppendMetadata(p.key, p.value)
		}
	}
	return tagged
}
