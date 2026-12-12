package messaging

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin/backoff"
)

func TestMessageEqualBranches(t *testing.T) {
	now := time.Now()
	ref := NewSimpleMessageReference("1", "k")
	m := Message{Ref: ref, Payload: []byte("p"), Headers: NewMessageHeaders(), Timestamp: now}

	m2 := m
	m2.Headers = NewMessageHeaders(MessageHeader{Name: "a", Value: "1"})
	if m.Equal(m2) {
		t.Fatal("different headers must differ")
	}

	m3 := m
	m3.Timestamp = now.Add(time.Second)
	if m.Equal(m3) {
		t.Fatal("different timestamp must differ")
	}

	m4 := m
	m4.Ref = nil
	if m.Equal(m4) {
		t.Fatal("nil ref must differ")
	}

	a := Message{Ref: nil}
	b := Message{Ref: nil}
	if !a.Equal(b) {
		t.Fatal("both nil refs must be equal")
	}
}

func TestErrorHandlerAllGetters(t *testing.T) {
	b := backoff.Fixed(time.Millisecond)

	r := NewRetryErrorHandler(true, b)
	if !r.Silent() || r.WaitBeforeRetry() != b || r.Retries() >= 0 {
		t.Fatal("retry handler getters mismatch")
	}

	i := NewIgnoreErrorHandler(2, true, b)
	if i.Retries() != 2 || !i.Silent() || i.WaitBeforeRetry() != b {
		t.Fatal("ignore handler getters mismatch")
	}

	pub := &stubPublisher{id: "p", client: &stubPublisherClient{policy: MessagePublisherClientPolicy{MaxHeadersSupported: 10}}}
	p := NewPublishErrorHandler(3, true, b, pub)
	if p.Retries() != 3 || !p.Silent() || p.WaitBeforeRetry() != b {
		t.Fatal("publish handler getters mismatch")
	}
}

func TestPublisherMiddleware(t *testing.T) {
	client := &recordingPublisherClient{policy: MessagePublisherClientPolicy{MaxHeadersSupported: 10}}
	wrapped := false
	mw := func(next PublishFunc) PublishFunc {
		return func(ctx context.Context, id MessagePublisherID, endpoint Endpoint, msg Message) error {
			wrapped = true
			return next(ctx, id, endpoint, msg)
		}
	}
	p, err := NewPublisher("p", client, Direct("ep"), WithPublisherMiddleware(mw))
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Publish(context.Background(), testMessage("1", "k")); err != nil {
		t.Fatal(err)
	}
	if !wrapped {
		t.Fatal("publish middleware not invoked")
	}
}

func TestPublisherMessageMiddlewareError(t *testing.T) {
	client := &recordingPublisherClient{policy: MessagePublisherClientPolicy{MaxHeadersSupported: 10}}
	errMW := func(next MessageFunc) MessageFunc {
		return func(ctx context.Context, endpoint Endpoint, msg Message) (Message, error) {
			return Message{}, errors.New("decorate failed")
		}
	}
	p, err := NewPublisher("p", client, Direct("ep"), WithMessageMiddleware(errMW))
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Publish(context.Background(), testMessage("1", "k")); err == nil {
		t.Fatal("expected message middleware error")
	}
}

func TestChunkRefs(t *testing.T) {
	refs := []MessageReference{NewSimpleMessageReference("1", "k"), NewSimpleMessageReference("2", "k")}
	if got := chunkRefs(refs, 0); len(got) != 1 || len(got[0]) != 2 {
		t.Fatalf("chunkRefs(0) = %v", got)
	}
	if got := chunkRefs(refs, 1); len(got) != 2 {
		t.Fatalf("chunkRefs(1) = %v, want 2 chunks", got)
	}
}

func TestEndpointValidatorClose(t *testing.T) {
	client := &stubValidatorClient{}
	v := NewEndpointValidator(client)
	if err := v.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestSubscriberGetters(t *testing.T) {
	s, err := NewSubscriber(validSubscriberConfig())
	if err != nil {
		t.Fatal(err)
	}
	if s.ID() != "sub" || s.Endpoint() != "ep" || s.Workers() != 1 || s.BufferSize() != 10 || s.MaxConcurrency() != 4 {
		t.Fatalf("getters mismatch")
	}
	if s.ErrorHandlerRegistry() == nil || s.ClientFactory() == nil || s.Handler() == nil {
		t.Fatal("nil required deps")
	}
}

func TestConsumerSubscribers(t *testing.T) {
	sub, _ := NewSubscriber(validSubscriberConfig())
	c, _ := NewConsumer(sub)
	if len(c.Subscribers()) != 1 {
		t.Fatalf("Subscribers() = %v", c.Subscribers())
	}
}

func TestConsumerStopTimeout(t *testing.T) {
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
		StopTimeout:          backoff.Fixed(100 * time.Millisecond),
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
	if err := consumer.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestConsumerParallelCommit(t *testing.T) {
	client := &stubConsumerClient{
		messages: []Message{
			testMessage("1", "k"), testMessage("2", "k"), testMessage("3", "k"),
			testMessage("4", "k"), testMessage("5", "k"),
		},
	}
	policy := permissivePolicy()
	policy.MaxCommitSize = 2
	policy.AllowParallelCommit = true
	factory := &stubConsumerClientFactory{policy: policy, client: client}

	processed := make(chan struct{}, 5)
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
		MaxConcurrency:       8,
		CommitInterval:       backoff.Fixed(50 * time.Millisecond),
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

	for i := 0; i < 5; i++ {
		select {
		case <-processed:
		case <-time.After(3 * time.Second):
			t.Fatal("timeout waiting for processing")
		}
	}

	deadline := time.Now().Add(3 * time.Second)
	for client.committedCount() < 5 {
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
		t.Fatalf("commits = %d, want 3 (5 refs chunked by 2)", commits)
	}
}
