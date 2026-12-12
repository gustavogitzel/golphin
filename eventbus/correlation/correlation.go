// Package correlation provides eventbus middlewares that propagate the causal
// chain (correlation_id / causation_id / trigger_user_id) and the technical
// trace path (trace_id / span_id) automatically from a handled event onto the
// events it produces. This closes the "command → event → event" causal chain
// without the handler having to call golphin.PropagateCausation manually.
package correlation

import (
	"context"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventbus"
	"github.com/gustavogitzel/golphin/tracing"
)

// HandlerMiddleware sets the causal cause in ctx from the handled event, so any
// event dispatched while handling it inherits correlation_id / causation_id /
// trigger_user_id automatically.
func HandlerMiddleware() eventbus.HandlerMiddleware {
	return func(next eventbus.HandleFunc) eventbus.HandleFunc {
		return func(ctx context.Context, event eventbus.HandledEvent) error {
			correlationID, causationID, triggerUserID := golphin.CausalCauseFromEvent(event.Dispatched.Event)
			ctx = golphin.WithCausalCause(ctx, correlationID, causationID, triggerUserID)
			return next(ctx, event)
		}
	}
}

// DispatchMiddleware tags an outgoing event with the causal chain and the
// trace/span path from ctx, but only for keys the event does not already carry
// (so command-produced events and re-dispatched events keep their own metadata).
func DispatchMiddleware() eventbus.DispatchMiddleware {
	return func(next eventbus.DispatchFunc) eventbus.DispatchFunc {
		return func(ctx context.Context, event eventbus.DispatchedEvent) error {
			return next(ctx, tag(ctx, event))
		}
	}
}

func tag(ctx context.Context, event eventbus.DispatchedEvent) eventbus.DispatchedEvent {
	e := event.Event
	m := e.Metadata()

	if correlationID, causationID, triggerUserID, ok := golphin.CausalCauseFrom(ctx); ok {
		if m[golphin.CorrelationIDKey] == "" && correlationID != "" {
			e = golphin.AppendMetadata(e, golphin.CorrelationIDKey, correlationID)
		}
		if m[golphin.CausationIDKey] == "" && causationID != "" {
			e = golphin.AppendMetadata(e, golphin.CausationIDKey, causationID)
		}
		if m[golphin.TriggerUserIDKey] == "" && triggerUserID != "" {
			e = golphin.AppendMetadata(e, golphin.TriggerUserIDKey, triggerUserID)
		}
	}
	if traceID, spanID, ok := tracing.TraceIDsFromContext(ctx); ok {
		if m[golphin.TraceIDKey] == "" {
			e = golphin.AppendMetadata(e, golphin.TraceIDKey, traceID)
		}
		if m[golphin.SpanIDKey] == "" {
			e = golphin.AppendMetadata(e, golphin.SpanIDKey, spanID)
		}
	}

	event.Event = e
	return event
}
