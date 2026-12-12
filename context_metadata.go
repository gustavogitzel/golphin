package golphin

import (
	"context"
	"reflect"
)

// Reserved metadata keys for causal correlation. These are generic
// (vendor-agnostic) keys carried on command/event Metadata: they let you
// reconstruct "which request/command/event caused this" across services.
// They are distinct from tracing — tracing carries the technical path (spans),
// correlation carries the business cause.
const (
	// CorrelationIDKey holds the id of the originating request/trigger that
	// started the whole flow. It is preserved end-to-end across commands,
	// events and messages.
	CorrelationIDKey = "correlation_id"
	// CausationIDKey holds the id of the command or event that directly
	// produced this one (the immediate parent in the causal chain).
	CausationIDKey = "causation_id"
	// TriggerUserIDKey holds the id of the user that triggered the flow.
	TriggerUserIDKey = "trigger_user_id"
	// TraceIDKey holds the OpenTelemetry trace id (W3C hex) of the technical
	// path that produced this message. Distinct from the business cause above:
	// tracing carries the technical path (spans), correlation carries the cause.
	TraceIDKey = "trace_id"
	// SpanIDKey holds the OpenTelemetry span id (W3C hex) of the producing span.
	SpanIDKey = "span_id"
)

// contextKey is an unexported context key type so correlation values stored in
// context.Context never collide with other packages' keys.
type contextKey struct{ name string }

// correlationIDContextKey carries the correlation id through context.Context.
var correlationIDContextKey = contextKey{name: CorrelationIDKey}

// triggerUserIDContextKey carries the triggering user id through context.Context.
var triggerUserIDContextKey = contextKey{name: TriggerUserIDKey}

// WithCorrelationID returns a context carrying the given correlation id. It is
// set at the entry point (e.g. the HTTP adapter) and read later by the command
// handler to tag the produced events.
func WithCorrelationID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, correlationIDContextKey, id)
}

// CorrelationIDFrom returns the correlation id carried by ctx, and whether it
// was present.
func CorrelationIDFrom(ctx context.Context) (string, bool) {
	id, ok := ctx.Value(correlationIDContextKey).(string)
	return id, ok
}

// WithTriggerUserID returns a context carrying the given triggering user id. It
// is set at the entry point (e.g. the HTTP adapter) and read later by the
// command handler to tag the produced events.
func WithTriggerUserID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, triggerUserIDContextKey, id)
}

// TriggerUserIDFrom returns the triggering user id carried by ctx, and whether
// it was present.
func TriggerUserIDFrom(ctx context.Context) (string, bool) {
	id, ok := ctx.Value(triggerUserIDContextKey).(string)
	return id, ok
}

// CorrelationIDFromMetadata returns the correlation id carried by the metadata,
// or "" when absent.
func CorrelationIDFromMetadata(m map[string]string) string {
	return m[CorrelationIDKey]
}

// CausationIDFromMetadata returns the causation id carried by the metadata, or
// "" when absent.
func CausationIDFromMetadata(m map[string]string) string {
	return m[CausationIDKey]
}

// TriggerUserIDFromMetadata returns the triggering user id carried by the
// metadata, or "" when absent.
func TriggerUserIDFromMetadata(m map[string]string) string {
	return m[TriggerUserIDKey]
}

// PropagateCausation carries the causal chain from a source event onto a target
// event: it copies the correlation_id (preserving the originating request) and
// sets causation_id to the source event id (the immediate parent). Use it when a
// handler consumes an event and produces a NEW event/command. If the target does
// not implement MutableMetadataEvent, it is returned unchanged.
func PropagateCausation[E Event](from Event, to E) E {
	tagged := to
	pairs := []struct{ key, value string }{
		{CausationIDKey, string(from.EventID())},
	}
	if id := CorrelationIDFromMetadata(from.Metadata()); id != "" {
		pairs = append(pairs, struct{ key, value string }{CorrelationIDKey, id})
	}
	if id := TriggerUserIDFromMetadata(from.Metadata()); id != "" {
		pairs = append(pairs, struct{ key, value string }{TriggerUserIDKey, id})
	}
	for _, p := range pairs {
		if mutable, ok := any(tagged).(MutableMetadataEvent[E]); ok {
			tagged = mutable.AppendMetadata(p.key, p.value)
		}
	}
	return tagged
}

// causalCause carries the causal chain to propagate onto produced messages. It
// is stored in context.Context so dispatch middlewares (which only see the
// erased Event type) can tag outgoing messages automatically.
type causalCause struct {
	correlationID string
	causationID   string
	triggerUserID string
}

// causalCauseKey carries the causal chain through context.Context.
var causalCauseKey = contextKey{name: "causal_cause"}

// WithCausalCause returns ctx carrying the causal chain to propagate onto
// messages produced while handling the current message. correlationID is the
// originating request; causationID the immediate parent (command/event id);
// triggerUserID the originating user. Set by the eventbus handler middleware;
// read by the dispatch middleware.
func WithCausalCause(ctx context.Context, correlationID, causationID, triggerUserID string) context.Context {
	return context.WithValue(ctx, causalCauseKey, causalCause{correlationID, causationID, triggerUserID})
}

// CausalCauseFrom returns the causal chain carried by ctx, if any.
func CausalCauseFrom(ctx context.Context) (correlationID, causationID, triggerUserID string, ok bool) {
	c, ok := ctx.Value(causalCauseKey).(causalCause)
	return c.correlationID, c.causationID, c.triggerUserID, ok
}

// CausalCauseFromEvent builds the causal chain from an event: its correlation_id
// and trigger_user_id metadata, with the event's own id as the causation_id
// (the immediate parent).
func CausalCauseFromEvent(e Event) (correlationID, causationID, triggerUserID string) {
	m := e.Metadata()
	return CorrelationIDFromMetadata(m), string(e.EventID()), TriggerUserIDFromMetadata(m)
}

// AppendMetadata tags an arbitrary Event immutably via reflection, returning the
// new event. It works for any Event whose concrete type implements
// MutableMetadataEvent (reflection resolves the concrete type). Events without
// an AppendMetadata method are returned unchanged. This is the non-generic
// counterpart of MutableMetadataEvent.AppendMetadata, for infrastructure
// (dispatch middlewares) that only sees the erased Event type.
func AppendMetadata(e Event, key, value string) Event {
	v := reflect.ValueOf(e)
	if v.Kind() == reflect.Ptr {
		v = v.Elem()
	}
	m := v.MethodByName("AppendMetadata")
	if !m.IsValid() || m.Type().NumIn() != 2 || m.Type().NumOut() != 1 {
		return e
	}
	results := m.Call([]reflect.Value{reflect.ValueOf(key), reflect.ValueOf(value)})
	if tagged, ok := results[0].Interface().(Event); ok {
		return tagged
	}
	return e
}
