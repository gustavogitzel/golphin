package messaging

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin/backoff"
)

type myError struct{}

func (myError) Error() string { return "my error" }

type countingHandler struct {
	mu    sync.Mutex
	calls int
	err   error
}

func (h *countingHandler) Handle(context.Context, Message) error {
	h.mu.Lock()
	h.calls++
	err := h.err
	h.mu.Unlock()
	return err
}

func (h *countingHandler) count() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.calls
}

func TestConsumerErrorRetryThenIgnore(t *testing.T) {
	client := &stubConsumerClient{messages: []Message{testMessage("1", "k")}}
	factory := &stubConsumerClientFactory{policy: permissivePolicy(), client: client}

	handler := &countingHandler{err: myError{}}
	registryCfg := NewErrorHandlerRegistryConfig()
	registryCfg.Ignore[myError](1, nil, false)

	sub, err := NewSubscriber(SubscriberConfig{
		ID:                   "sub",
		Endpoint:             "ep",
		Workers:              1,
		PollTimeout:          backoff.Fixed(time.Millisecond),
		PollSize:             10,
		BufferSize:           10,
		MaxConcurrency:       4,
		CommitInterval:       backoff.Fixed(10 * time.Millisecond),
		Handler:              handler,
		ErrorHandlerRegistry: registryCfg.Build(),
		ClientFactory:        factory,
	})
	if err != nil {
		t.Fatal(err)
	}

	consumer, _ := NewConsumer(sub)
	if err := consumer.Start(context.Background()); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for client.committedCount() < 1 {
		if time.Now().After(deadline) {
			t.Fatal("timeout waiting for commit (message should be ignored after retry)")
		}
		time.Sleep(time.Millisecond)
	}

	_ = consumer.Stop(context.Background())

	if got := handler.count(); got != 2 {
		t.Fatalf("handler calls = %d, want 2 (initial + retry)", got)
	}
}

func TestConsumerCommitChunked(t *testing.T) {
	client := &stubConsumerClient{
		messages: []Message{testMessage("1", "k"), testMessage("2", "k"), testMessage("3", "k")},
	}
	policy := permissivePolicy()
	policy.MaxCommitSize = 1
	factory := &stubConsumerClientFactory{policy: policy, client: client}

	processed := make(chan struct{}, 3)
	handler := handlerFunc(func(ctx context.Context, msg Message) error {
		processed <- struct{}{}
		return nil
	})

	sub, err := NewSubscriber(SubscriberConfig{
		ID:                   "sub",
		Endpoint:             "ep",
		Workers:              1,
		PollTimeout:          backoff.Fixed(time.Millisecond),
		PollSize:             10,
		BufferSize:           10,
		MaxConcurrency:       4,
		CommitInterval:       backoff.Fixed(10 * time.Millisecond),
		Handler:              handler,
		ErrorHandlerRegistry: NewErrorHandlerRegistryConfig().Build(),
		ClientFactory:        factory,
	})
	if err != nil {
		t.Fatal(err)
	}

	consumer, _ := NewConsumer(sub)
	if err := consumer.Start(context.Background()); err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 3; i++ {
		select {
		case <-processed:
		case <-time.After(3 * time.Second):
			t.Fatal("timeout waiting for processing")
		}
	}

	deadline := time.Now().Add(3 * time.Second)
	for client.committedCount() < 3 {
		if time.Now().After(deadline) {
			t.Fatal("timeout waiting for commits")
		}
		time.Sleep(time.Millisecond)
	}

	_ = consumer.Stop(context.Background())

	client.mu.Lock()
	commits := len(client.committed)
	client.mu.Unlock()
	if commits != 3 {
		t.Fatalf("commits = %d, want 3 (chunked by MaxCommitSize=1)", commits)
	}
}

type expiredClient struct {
	*stubConsumerClient
}

func (e *expiredClient) HasExpired(context.Context, MessageReference) (bool, error) {
	return true, nil
}

func TestConsumerExpiredMessage(t *testing.T) {
	client := &expiredClient{stubConsumerClient: &stubConsumerClient{messages: []Message{testMessage("1", "k")}}}
	factory := &stubConsumerClientFactory{policy: permissivePolicy(), client: client}

	handler := &countingHandler{}
	sub, err := NewSubscriber(SubscriberConfig{
		ID:                   "sub",
		Endpoint:             "ep",
		Workers:              1,
		PollTimeout:          backoff.Fixed(time.Millisecond),
		PollSize:             10,
		BufferSize:           10,
		MaxConcurrency:       4,
		CommitInterval:       backoff.Fixed(10 * time.Millisecond),
		Handler:              handler,
		ErrorHandlerRegistry: NewErrorHandlerRegistryConfig().Build(),
		ClientFactory:        factory,
	})
	if err != nil {
		t.Fatal(err)
	}

	consumer, _ := NewConsumer(sub)
	if err := consumer.Start(context.Background()); err != nil {
		t.Fatal(err)
	}

	// expired message must not be handled nor committed
	time.Sleep(100 * time.Millisecond)
	_ = consumer.Stop(context.Background())

	if handler.count() != 0 {
		t.Fatalf("handler calls = %d, want 0 (expired)", handler.count())
	}
}

func TestErrorHandlerRegistryConfigHelpers(t *testing.T) {
	cfg := NewErrorHandlerRegistryConfig()
	cfg.Retry[myError](backoff.Fixed(time.Millisecond), true)
	cfg.Ignore[testError](2, nil, false)
	cfg.Publish[testError](1, nil, false, &stubPublisher{id: "p", client: &stubPublisherClient{policy: MessagePublisherClientPolicy{MaxHeadersSupported: 10}}})
	cfg.Default(NewRetryErrorHandler(false, nil))

	if cfg.Build() == nil {
		t.Fatal("Build() = nil")
	}
}

func TestErrorHandlerGetters(t *testing.T) {
	b := backoff.Fixed(time.Millisecond)
	h := NewIgnoreErrorHandler(2, true, b)
	if !h.Silent() {
		t.Fatal("Silent() = false, want true")
	}
	if h.WaitBeforeRetry() != b {
		t.Fatal("WaitBeforeRetry() mismatch")
	}
}
