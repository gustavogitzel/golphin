package messaging

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin/backoff"
)

type flakyCommitClient struct {
	*stubConsumerClient
	mu      sync.Mutex
	calls   int
	failFor int
}

func (c *flakyCommitClient) Commit(ctx context.Context, refs []MessageReference) (MessageBatchResult, error) {
	c.mu.Lock()
	c.calls++
	fail := c.calls <= c.failFor
	c.mu.Unlock()
	if fail {
		failed := make([]MessageError, len(refs))
		for i, r := range refs {
			failed[i] = MessageError{Ref: r, Err: errors.New("flaky")}
		}
		return MessageBatchResult{Failed: failed}, nil
	}
	return c.stubConsumerClient.Commit(ctx, refs)
}

func TestConsumerCommitRetry(t *testing.T) {
	flaky := &flakyCommitClient{stubConsumerClient: &stubConsumerClient{messages: []Message{testMessage("1", "k")}}, failFor: 1}
	factory := &stubConsumerClientFactory{policy: permissivePolicy(), client: flaky}

	processed := make(chan struct{})
	handler := handlerFunc(func(ctx context.Context, msg Message) error {
		close(processed)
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
		CommitInterval:       backoff.Fixed(time.Millisecond),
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

	select {
	case <-processed:
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting for processing")
	}

	deadline := time.Now().Add(3 * time.Second)
	for flaky.committedCount() < 1 {
		if time.Now().After(deadline) {
			t.Fatal("timeout waiting for commit after retry")
		}
		time.Sleep(time.Millisecond)
	}

	_ = consumer.Stop(context.Background())

	flaky.mu.Lock()
	calls := flaky.calls
	flaky.mu.Unlock()
	if calls < 2 {
		t.Fatalf("commit calls = %d, want >= 2 (retry after failure)", calls)
	}
}

type errorCommitClient struct {
	*stubConsumerClient
}

func (c *errorCommitClient) Commit(context.Context, []MessageReference) (MessageBatchResult, error) {
	return MessageBatchResult{}, errors.New("commit error")
}

func TestConsumerCommitErrorConvertsToFailed(t *testing.T) {
	base := &stubConsumerClient{messages: []Message{testMessage("1", "k")}}
	client := &errorCommitClient{stubConsumerClient: base}
	factory := &stubConsumerClientFactory{policy: permissivePolicy(), client: client}

	processed := make(chan struct{})
	handler := handlerFunc(func(ctx context.Context, msg Message) error {
		close(processed)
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
		CommitInterval:       backoff.Fixed(time.Millisecond),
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

	select {
	case <-processed:
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting for processing")
	}

	// the commit keeps failing; stop the consumer and ensure no deadlock
	_ = consumer.Stop(context.Background())
}

func TestConsumerProcessTimeout(t *testing.T) {
	client := &stubConsumerClient{messages: []Message{testMessage("1", "k")}}
	factory := &stubConsumerClientFactory{policy: permissivePolicy(), client: client}

	processed := make(chan struct{})
	handler := handlerFunc(func(ctx context.Context, msg Message) error {
		close(processed)
		return nil
	})

	sub, err := NewSubscriber(SubscriberConfig{
		ID:                   "sub",
		Endpoint:             "ep",
		Workers:              1,
		PollTimeout:          backoff.Fixed(time.Millisecond),
		ProcessTimeout:       backoff.Fixed(100 * time.Millisecond),
		PollSize:             10,
		BufferSize:           10,
		MaxConcurrency:       4,
		CommitInterval:       backoff.Fixed(time.Millisecond),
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

	select {
	case <-processed:
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting for processing with processTimeout")
	}
	_ = consumer.Stop(context.Background())
}

type failingFactory struct {
	policy MessageConsumerClientPolicy
}

func (f *failingFactory) Policy() MessageConsumerClientPolicy { return f.policy }
func (f *failingFactory) Create(context.Context, MessageSubscriber, WorkerID) (MessageConsumerClient, error) {
	return nil, errors.New("create failed")
}

func TestConsumerFailingOpen(t *testing.T) {
	factory := &failingFactory{policy: permissivePolicy()}
	sub, err := NewSubscriber(SubscriberConfig{
		ID:                   "sub",
		Endpoint:             "ep",
		Workers:              1,
		PollTimeout:          backoff.Fixed(time.Millisecond),
		PollSize:             10,
		BufferSize:           10,
		MaxConcurrency:       4,
		CommitInterval:       backoff.Fixed(time.Millisecond),
		Handler:              handlerFunc(func(context.Context, Message) error { return nil }),
		ErrorHandlerRegistry: NewErrorHandlerRegistryConfig().Build(),
		ClientFactory:        factory,
	})
	if err != nil {
		t.Fatal(err)
	}

	consumer, _ := NewConsumer(sub)
	if err := consumer.Start(context.Background()); err == nil {
		t.Fatal("expected open error")
	}
}

type subscribeErrorClient struct {
	*stubConsumerClient
}

func (c *subscribeErrorClient) Subscribe(context.Context) error {
	return errors.New("subscribe failed")
}

func TestConsumerFailingSubscribe(t *testing.T) {
	client := &subscribeErrorClient{stubConsumerClient: &stubConsumerClient{}}
	factory := &stubConsumerClientFactory{policy: permissivePolicy(), client: client}

	sub, err := NewSubscriber(SubscriberConfig{
		ID:                   "sub",
		Endpoint:             "ep",
		Workers:              1,
		PollTimeout:          backoff.Fixed(time.Millisecond),
		PollSize:             10,
		BufferSize:           10,
		MaxConcurrency:       4,
		CommitInterval:       backoff.Fixed(time.Millisecond),
		Handler:              handlerFunc(func(context.Context, Message) error { return nil }),
		ErrorHandlerRegistry: NewErrorHandlerRegistryConfig().Build(),
		ClientFactory:        factory,
	})
	if err != nil {
		t.Fatal(err)
	}

	consumer, _ := NewConsumer(sub)
	if err := consumer.Start(context.Background()); err == nil {
		t.Fatal("expected subscribe error")
	}
}

func TestPolicyValidateTimeouts(t *testing.T) {
	policy := permissivePolicy()
	policy.MinPollTimeout = 50 * time.Millisecond
	policy.MinCommitInterval = 50 * time.Millisecond

	cfg := validSubscriberConfig()
	cfg.PollTimeout = backoff.Fixed(1 * time.Millisecond)    // below min
	cfg.CommitInterval = backoff.Fixed(1 * time.Millisecond) // below min
	cfg.ClientFactory = &stubConsumerClientFactory{policy: policy, client: &stubConsumerClient{}}

	if _, err := NewSubscriber(cfg); err == nil {
		t.Fatal("expected pollTimeout validation error")
	}
}

func TestPublisherGetters(t *testing.T) {
	client := &recordingPublisherClient{policy: MessagePublisherClientPolicy{MaxHeadersSupported: 10}}
	p, _ := NewPublisher("pub", client, FanOut("a", "b"))
	if p.ID() != "pub" {
		t.Fatalf("ID() = %v", p.ID())
	}
	if p.Client() == nil {
		t.Fatal("Client() = nil")
	}
	if len(p.Endpoints()) != 2 {
		t.Fatalf("Endpoints() = %v", p.Endpoints())
	}
}

func TestMessageHelpers(t *testing.T) {
	h := NewMessageHeaders(MessageHeader{Name: "a", Value: "1"})
	if len(h.ToMap()) != 1 {
		t.Fatalf("ToMap len = %d", len(h.ToMap()))
	}
	if len(EmptyMessageBatchResult().Successful) != 0 {
		t.Fatal("EmptyMessageBatchResult must be empty")
	}
	if Endpoint("e").String() != "e" || MessageID("i").String() != "i" || MessageKey("k").String() != "k" {
		t.Fatal("value type String() mismatch")
	}
}
