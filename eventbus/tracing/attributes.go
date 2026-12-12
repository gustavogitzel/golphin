// Package tracing provides OpenTelemetry spans for event bus dispatch and
// handling, mirroring the logging and metrics packages.
package tracing

import (
	"reflect"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventbus"
	"go.opentelemetry.io/otel/attribute"
)

// eventAttributes builds the standard span attributes for a dispatched event:
// event_type, event_id, aggregate (name), aggregate_id and, when carried by the
// event metadata, correlation_id.
func eventAttributes(dispatched eventbus.DispatchedEvent) []attribute.KeyValue {
	attrs := []attribute.KeyValue{
		attribute.String("event_type", reflect.TypeOf(dispatched.Event).String()),
		attribute.String("event_id", string(dispatched.Event.EventID())),
		attribute.String("aggregate", dispatched.AggregateKey.AggregateType),
		attribute.String("aggregate_id", dispatched.AggregateKey.AggregateID),
	}
	if corr := golphin.CorrelationIDFromMetadata(dispatched.Event.Metadata()); corr != "" {
		attrs = append(attrs, attribute.String(golphin.CorrelationIDKey, corr))
	}
	return attrs
}
