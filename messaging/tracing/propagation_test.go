package tracing

import (
	"context"
	"testing"

	"github.com/gustavogitzel/golphin/backoff"
	"github.com/gustavogitzel/golphin/messaging"
	"github.com/gustavogitzel/golphin/tracing"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func newTestProvider(t *testing.T) *tracetest.SpanRecorder {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	otel.SetTracerProvider(provider)
	t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })
	return recorder
}

func newMessage() messaging.Message {
	return messaging.Message{Headers: messaging.NewMessageHeaders()}
}

func TestHeadersCarrierRoundTrip(t *testing.T) {
	newTestProvider(t)

	c := &headersCarrier{headers: messaging.NewMessageHeaders()}
	ctx, span := tracing.StartSpan(context.Background(), "producer")
	defer span.End()

	Propagator.Inject(ctx, c)
	if c.Get("traceparent") == "" {
		t.Fatal("Inject must write traceparent")
	}

	extracted := Propagator.Extract(context.Background(), c)
	if !trace.SpanContextFromContext(extracted).IsValid() {
		t.Fatal("Extract must restore a valid span context")
	}
}

func TestTracePropagationMessageMiddleware(t *testing.T) {
	newTestProvider(t)

	ctx, span := tracing.StartSpan(context.Background(), "producer")
	defer span.End()

	called := false
	next := messaging.MessageFunc(func(ctx context.Context, endpoint messaging.Endpoint, msg messaging.Message) (messaging.Message, error) {
		called = true
		return msg, nil
	})
	wrapped := TracePropagationMessageMiddleware()(next)

	out, err := wrapped(ctx, messaging.Endpoint("queue"), newMessage())
	if err != nil {
		t.Fatalf("publish: %v", err)
	}
	if !called {
		t.Fatal("next was not called")
	}
	if _, ok := out.Headers.Get("traceparent"); !ok {
		t.Fatal("traceparent header must be injected")
	}
}

func TestTracePropagationProcessing(t *testing.T) {
	recorder := newTestProvider(t)

	msg := newMessage()
	msg.Headers = msg.Headers.With(messaging.MessageHeader{
		Name:  "traceparent",
		Value: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
	})

	next := messaging.ProcessingFunc(func(ctx context.Context, wc messaging.WorkerContext, msg messaging.Message, counter messaging.MessageErrorCounter) error {
		return nil
	})
	wrapped := TracePropagationProcessing()(next)

	wc := messaging.WorkerContext{Subscriber: stubSubscriber{endpoint: "order-events"}}
	if err := wrapped(context.Background(), wc, msg, messaging.NewMessageErrorCounter()); err != nil {
		t.Fatalf("processing: %v", err)
	}

	ended := recorder.Ended()
	if len(ended) != 1 {
		t.Fatalf("ended spans = %d, want 1", len(ended))
	}
	if got := ended[0].Name(); got != "messaging.process" {
		t.Fatalf("span name = %q, want messaging.process", got)
	}
	// The extracted trace id must match the injected one, not a fresh trace.
	if got := ended[0].SpanContext().TraceID().String(); got != "4bf92f3577b34da6a3ce929d0e0e4736" {
		t.Fatalf("trace id = %q, want the extracted trace id", got)
	}
}

// stubSubscriber is a minimal MessageSubscriber used only to expose an endpoint.
type stubSubscriber struct {
	endpoint messaging.Endpoint
}

func (s stubSubscriber) ID() messaging.MessageSubscriberID { return "stub" }
func (s stubSubscriber) Endpoint() messaging.Endpoint      { return s.endpoint }
func (s stubSubscriber) Workers() int                      { return 1 }
func (s stubSubscriber) StopTimeout() backoff.Backoff      { return nil }
func (s stubSubscriber) ProcessTimeout() backoff.Backoff   { return nil }
func (s stubSubscriber) PollTimeout() backoff.Backoff      { return nil }
func (s stubSubscriber) PollSize() int                     { return 1 }
func (s stubSubscriber) BufferSize() int                   { return 1 }
func (s stubSubscriber) MaxConcurrency() int               { return 1 }
func (s stubSubscriber) CommitInterval() backoff.Backoff   { return nil }
func (s stubSubscriber) IgnoreOrdering() bool              { return false }
func (s stubSubscriber) Handler() messaging.MessageConsumerHandler {
	return nil
}
func (s stubSubscriber) ErrorHandlerRegistry() messaging.MessageErrorHandlerRegistry {
	return nil
}
func (s stubSubscriber) ClientFactory() messaging.MessageConsumerClientFactory {
	return nil
}
func (s stubSubscriber) MessageMiddlewares() []messaging.MessageMiddleware {
	return nil
}
func (s stubSubscriber) SubscriberMiddlewares() []messaging.SubscriberMiddleware {
	return nil
}

var _ messaging.MessageSubscriber = stubSubscriber{}
