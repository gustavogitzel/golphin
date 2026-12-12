package messaging

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin/backoff"
)

func TestConsumerStartStop(t *testing.T) {
	client := &stubConsumerClient{
		messages: []Message{testMessage("1", "k1"), testMessage("2", "k2")},
	}
	factory := &stubConsumerClientFactory{policy: permissivePolicy(), client: client}

	processed := make(chan Message, 10)
	handler := handlerFunc(func(ctx context.Context, msg Message) error {
		processed <- msg
		return nil
	})

	sub, err := NewSubscriber(SubscriberConfig{
		ID:                   "sub",
		Endpoint:             "ep",
		Workers:              1,
		PollTimeout:          backoff.Fixed(10 * time.Millisecond),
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

	consumer, err := NewConsumer(sub)
	if err != nil {
		t.Fatal(err)
	}

	if err := consumer.Start(context.Background()); err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 2; i++ {
		select {
		case <-processed:
		case <-time.After(3 * time.Second):
			t.Fatal("timeout waiting for message processing")
		}
	}

	if err := consumer.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !client.wasClosed() {
		t.Fatal("client must be closed on stop")
	}
}

func TestConsumerIdempotentStart(t *testing.T) {
	client := &stubConsumerClient{}
	factory := &stubConsumerClientFactory{policy: permissivePolicy(), client: client}

	sub, err := NewSubscriber(SubscriberConfig{
		ID:                   "sub",
		Endpoint:             "ep",
		Workers:              2,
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

	cons, _ := NewConsumer(sub)

	if err := cons.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := cons.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	// 2 workers from the first Start; the second Start must not add more
	if len(cons.(*consumer).running) != 2 {
		t.Fatalf("running workers = %d, want 2 (idempotent)", len(cons.(*consumer).running))
	}
	if err := cons.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestConsumerDuplicateEndpoint(t *testing.T) {
	sub1, _ := NewSubscriber(validSubscriberConfig())

	cfg2 := validSubscriberConfig()
	cfg2.ID = "sub2"
	sub2, _ := NewSubscriber(cfg2)

	if _, err := NewConsumer(sub1, sub2); err == nil {
		t.Fatal("duplicate endpoint must fail")
	}
}

func TestConsumerCommits(t *testing.T) {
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

	select {
	case <-processed:
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting for processing")
	}

	deadline := time.Now().Add(3 * time.Second)
	for client.committedCount() < 1 {
		if time.Now().After(deadline) {
			t.Fatal("timeout waiting for commit")
		}
		time.Sleep(time.Millisecond)
	}

	_ = consumer.Stop(context.Background())
}

func TestConsumerPreservesOrderingPerKey(t *testing.T) {
	client := &stubConsumerClient{
		messages: []Message{
			testMessage("1", "k"),
			testMessage("2", "k"),
			testMessage("3", "k"),
		},
	}
	factory := &stubConsumerClientFactory{policy: permissivePolicy(), client: client}

	var processed []MessageID
	done := make(chan struct{})
	var mu sync.Mutex

	handler := handlerFunc(func(ctx context.Context, msg Message) error {
		mu.Lock()
		processed = append(processed, msg.Ref.ID())
		n := len(processed)
		mu.Unlock()
		if n == 3 {
			close(done)
		}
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
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting for processing")
	}

	_ = consumer.Stop(context.Background())

	mu.Lock()
	defer mu.Unlock()
	for i, id := range processed {
		want := MessageID(string(rune('1' + i)))
		if id != want {
			t.Fatalf("order = %v, want [1 2 3] (per-key ordering)", processed)
		}
	}
}
