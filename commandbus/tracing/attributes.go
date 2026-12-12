// Package tracing provides OpenTelemetry spans for command bus dispatch and
// handling, mirroring the logging and metrics packages.
package tracing

import (
	"context"
	"reflect"

	"github.com/gustavogitzel/golphin/commandbus"
	"github.com/gustavogitzel/golphin/tracing"
	"go.opentelemetry.io/otel/attribute"
)

// commandAttributes builds the standard span attributes for a dispatched
// command: command_type, command_id, aggregate (name), aggregate_id and, when
// present, correlation_id.
func commandAttributes(ctx context.Context, dispatched commandbus.DispatchedCommand) []attribute.KeyValue {
	attrs := []attribute.KeyValue{
		attribute.String("command_type", reflect.TypeOf(dispatched.Command).String()),
		attribute.String("command_id", string(dispatched.Command.CommandID())),
		attribute.String("aggregate", dispatched.AggregateMetadata.Name),
		attribute.String("aggregate_id", dispatched.Command.AggregateID().String()),
	}
	if corr := tracing.CorrelationIDAttribute(ctx); corr.Value.AsString() != "" {
		attrs = append(attrs, corr)
	}
	return attrs
}
