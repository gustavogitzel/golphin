// Package tracing provides W3C TraceContext propagation for messaging: it
// injects the trace context on publish and restores it (plus a "messaging.process"
// span) on consume. It is vendor-agnostic — the W3C headers are read natively by
// Datadog, Jaeger and any other OTel backend.
package tracing

import (
	"context"

	"github.com/gustavogitzel/golphin/messaging"
	"github.com/gustavogitzel/golphin/tracing"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
)

// Propagator is the W3C TraceContext propagator used to carry the trace context
// across messages.
var Propagator = propagation.TraceContext{}

// TracePropagationMessageMiddleware injects the trace context (W3C
// traceparent/tracestate) from the active span in ctx into the message headers.
// Register it as the outermost message middleware on the publisher so outbound
// messages carry the correct trace.
func TracePropagationMessageMiddleware() messaging.MessageMiddleware {
	return func(next messaging.MessageFunc) messaging.MessageFunc {
		return func(ctx context.Context, endpoint messaging.Endpoint, msg messaging.Message) (messaging.Message, error) {
			carrier := &headersCarrier{headers: msg.Headers}
			Propagator.Inject(ctx, carrier)
			msg.Headers = carrier.headers
			return next(ctx, endpoint, msg)
		}
	}
}

// TracePropagationProcessing restores the trace context from the message headers
// and starts a "messaging.process" span around the handler. Register it as the
// outermost Processing hook on the subscriber so downstream calls inherit the
// trace and the span stays active while the handler runs.
func TracePropagationProcessing() func(next messaging.ProcessingFunc) messaging.ProcessingFunc {
	return func(next messaging.ProcessingFunc) messaging.ProcessingFunc {
		return func(ctx context.Context, wc messaging.WorkerContext, msg messaging.Message, counter messaging.MessageErrorCounter) error {
			carrier := &headersCarrier{headers: msg.Headers}
			ctx = Propagator.Extract(ctx, carrier)

			ctx, span := tracing.StartSpan(ctx, "messaging.process",
				attribute.String("messaging.destination", wc.Subscriber.Endpoint().String()),
				attribute.String("messaging.operation", "process"),
			)
			defer span.End()

			err := next(ctx, wc, msg, counter)
			if err != nil {
				span.RecordError(err)
				span.SetStatus(codes.Error, err.Error())
			}
			return err
		}
	}
}
