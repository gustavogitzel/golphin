package messaging

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin/backoff"
)

type testError struct{ msg string }

func (e testError) Error() string { return e.msg }

func TestRetryErrorHandler(t *testing.T) {
	h := NewRetryErrorHandler(false, backoff.Fixed(time.Millisecond))
	if h.Retries() >= 0 {
		t.Fatalf("Retries() = %d, want negative (retry forever)", h.Retries())
	}
	err := errors.New("boom")
	if got := h.Handle(context.Background(), Message{}, err, 1); got != err {
		t.Fatalf("Handle() = %v, want rethrown %v", got, err)
	}
}

func TestIgnoreErrorHandler(t *testing.T) {
	h := NewIgnoreErrorHandler(3, false, nil)
	if h.Retries() != 3 {
		t.Fatalf("Retries() = %d, want 3", h.Retries())
	}
	if err := h.Handle(context.Background(), Message{}, errors.New("x"), 4); err != nil {
		t.Fatalf("Handle() = %v, want nil (swallowed)", err)
	}
}

func TestPublishErrorHandler(t *testing.T) {
	client := &stubPublisherClient{policy: MessagePublisherClientPolicy{MaxHeadersSupported: 10}}
	publisher := &stubPublisher{id: "p", client: client}

	h := NewPublishErrorHandler(3, false, nil, publisher)
	err := testError{msg: "failed"}
	msg := testMessage("1", "k")

	if err := h.Handle(context.Background(), msg, err, 5); err != nil {
		t.Fatalf("Handle() = %v", err)
	}
	if client.publishedCount() != 1 {
		t.Fatalf("published = %d, want 1", client.publishedCount())
	}
	published := client.published[0]
	if v, _ := published.Headers.Get(errorTypeHeader); v.Value == "" {
		t.Fatalf("errorType header missing: %+v", published.Headers)
	}
	if v, _ := published.Headers.Get(errorCountHeader); v.Value != "5" {
		t.Fatalf("errorCount = %q, want 5", v.Value)
	}
}

func TestErrorHandlerRegistryExactAndRetryThreshold(t *testing.T) {
	cfg := NewErrorHandlerRegistryConfig()
	cfg.Ignore[testError](1, nil, false)
	registry := cfg.Build()

	err := testError{msg: "x"}

	// count <= retries → retry handler (rethrowing)
	h := registry.Find(context.Background(), err, 1)
	if _, ok := h.(RetryErrorHandler); !ok {
		t.Fatalf("Find(count=1) = %T, want RetryErrorHandler", h)
	}

	// count > retries → ignore handler
	h = registry.Find(context.Background(), err, 2)
	if _, ok := h.(IgnoreErrorHandler); !ok {
		t.Fatalf("Find(count=2) = %T, want IgnoreErrorHandler", h)
	}
}

func TestErrorHandlerRegistryDefault(t *testing.T) {
	cfg := NewErrorHandlerRegistryConfig()
	registry := cfg.Build()

	err := testError{msg: "unknown"}
	h := registry.Find(context.Background(), err, 1)
	if _, ok := h.(RetryErrorHandler); !ok {
		t.Fatalf("default handler = %T, want RetryErrorHandler", h)
	}
}

func TestErrorHandlerRegistryWrappedError(t *testing.T) {
	cfg := NewErrorHandlerRegistryConfig()
	cfg.Ignore[testError](1, nil, false)
	registry := cfg.Build()

	base := testError{msg: "inner"}
	wrapped := errors.Join(base, errors.New("context"))

	h := registry.Find(context.Background(), wrapped, 2)
	if _, ok := h.(IgnoreErrorHandler); !ok {
		t.Fatalf("Find(wrapped) = %T, want IgnoreErrorHandler", h)
	}
}
