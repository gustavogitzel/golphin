package datadog

import (
	"os"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	ddopentelemetry "gopkg.in/DataDog/dd-trace-go.v1/ddtrace/opentelemetry"
	"gopkg.in/DataDog/dd-trace-go.v1/ddtrace/tracer"
)

// Start initializes the Datadog tracer and wires it as the OpenTelemetry
// provider, opt-in via the DD_ENV environment variable (empty = no-op, OTel
// stays on its noop provider). It returns a shutdown func to call on process
// exit.
//
// It is the runtime companion of Enable (which sets the service name used by the
// contribs): Start must be called once at process entry, before any span is
// created, so the OTel provider and the Datadog tracer are consistent.
func Start(service string) func() {
	if os.Getenv("DD_ENV") == "" {
		return func() {}
	}
	// NewTracerProvider starts the tracer itself (it forwards the options to
	// tracer.Start). Passing the service/env here avoids a double-start: calling
	// tracer.Start separately and then NewTracerProvider() with no options would
	// replace the configured tracer with a service-less one, dropping the service
	// name from every span (contribs and OTel alike).
	otel.SetTracerProvider(ddopentelemetry.NewTracerProvider(
		tracer.WithService(service),
		tracer.WithEnv(os.Getenv("DD_ENV")),
	))
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))
	return tracer.Stop
}
