package messaging

import (
	"context"
	"sync"
	"time"
)

// --- publisher stubs ---

type stubPublisherClient struct {
	policy    MessagePublisherClientPolicy
	mu        sync.Mutex
	published []Message
}

func (c *stubPublisherClient) Policy() MessagePublisherClientPolicy { return c.policy }

func (c *stubPublisherClient) Publish(_ context.Context, msg Message, _ Endpoint) error {
	c.mu.Lock()
	c.published = append(c.published, msg)
	c.mu.Unlock()
	return nil
}

func (c *stubPublisherClient) Close() error { return nil }

func (c *stubPublisherClient) publishedCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.published)
}

type stubPublisher struct {
	id     MessagePublisherID
	client *stubPublisherClient
}

func (p *stubPublisher) ID() MessagePublisherID { return p.id }
func (p *stubPublisher) Client() MessagePublisherClient {
	return p.client
}
func (p *stubPublisher) Endpoints() []Endpoint { return nil }
func (p *stubPublisher) Publish(ctx context.Context, msg Message) error {
	return p.client.Publish(ctx, msg, "ep")
}

// --- consumer client stubs ---

type stubConsumerClient struct {
	mu sync.Mutex

	messages     []Message
	committed    [][]MessageReference
	subscribed   bool
	unsubscribed bool
	aborted      bool
	closed       bool
	pollCalls    int
}

func (c *stubConsumerClient) Subscribe(context.Context) error {
	c.mu.Lock()
	c.subscribed = true
	c.mu.Unlock()
	return nil
}

func (c *stubConsumerClient) Unsubscribe(context.Context) error {
	c.mu.Lock()
	c.unsubscribed = true
	c.mu.Unlock()
	return nil
}

func (c *stubConsumerClient) Abort(context.Context) error {
	c.mu.Lock()
	c.aborted = true
	c.mu.Unlock()
	return nil
}

func (c *stubConsumerClient) Poll(context.Context) ([]Message, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pollCalls++
	if len(c.messages) == 0 {
		return nil, nil
	}
	out := c.messages
	c.messages = nil
	return out, nil
}

func (c *stubConsumerClient) HasExpired(context.Context, MessageReference) (bool, error) {
	return false, nil
}

func (c *stubConsumerClient) Commit(_ context.Context, refs []MessageReference) (MessageBatchResult, error) {
	c.mu.Lock()
	c.committed = append(c.committed, refs)
	c.mu.Unlock()
	return MessageBatchResult{Successful: refs}, nil
}

func (c *stubConsumerClient) Close(context.Context) error {
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	return nil
}

func (c *stubConsumerClient) committedCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, refs := range c.committed {
		n += len(refs)
	}
	return n
}

func (c *stubConsumerClient) wasClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

type stubConsumerClientFactory struct {
	policy MessageConsumerClientPolicy
	client MessageConsumerClient
}

func (f *stubConsumerClientFactory) Policy() MessageConsumerClientPolicy { return f.policy }

func (f *stubConsumerClientFactory) Create(context.Context, MessageSubscriber, WorkerID) (MessageConsumerClient, error) {
	return f.client, nil
}

// permissivePolicy has no minimums so any subscriber config passes validation.
func permissivePolicy() MessageConsumerClientPolicy {
	return MessageConsumerClientPolicy{
		MaxPollSize:         100,
		MinPollTimeout:      0,
		MaxCommitSize:       100,
		MinCommitInterval:   0,
		AllowParallelCommit: false,
	}
}

func testMessage(id MessageID, key MessageKey) Message {
	return Message{
		Ref:       NewSimpleMessageReference(id, key),
		Payload:   []byte("payload"),
		Headers:   NewMessageHeaders(),
		Timestamp: time.Now(),
	}
}

type handlerFunc func(ctx context.Context, msg Message) error

func (f handlerFunc) Handle(ctx context.Context, msg Message) error { return f(ctx, msg) }
