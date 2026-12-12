package messaging

import (
	"context"
	"sync"
	"testing"
)

type recordingPublisherClient struct {
	policy    MessagePublisherClientPolicy
	mu        sync.Mutex
	published []struct {
		endpoint Endpoint
		msg      Message
	}
}

func (c *recordingPublisherClient) Policy() MessagePublisherClientPolicy { return c.policy }

func (c *recordingPublisherClient) Publish(_ context.Context, msg Message, endpoint Endpoint) error {
	c.mu.Lock()
	c.published = append(c.published, struct {
		endpoint Endpoint
		msg      Message
	}{endpoint, msg})
	c.mu.Unlock()
	return nil
}

func (c *recordingPublisherClient) Close() error { return nil }

func (c *recordingPublisherClient) endpoints() []Endpoint {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]Endpoint, 0, len(c.published))
	for _, p := range c.published {
		out = append(out, p.endpoint)
	}
	return out
}

func (c *recordingPublisherClient) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.published)
}

func TestPublisherDirect(t *testing.T) {
	client := &recordingPublisherClient{policy: MessagePublisherClientPolicy{MaxHeadersSupported: 10}}
	p, err := NewPublisher("p", client, Direct("ep1"))
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Publish(context.Background(), testMessage("1", "k")); err != nil {
		t.Fatal(err)
	}
	if client.count() != 1 || client.endpoints()[0] != "ep1" {
		t.Fatalf("published endpoints = %v, want [ep1]", client.endpoints())
	}
}

func TestPublisherFanOut(t *testing.T) {
	client := &recordingPublisherClient{policy: MessagePublisherClientPolicy{MaxHeadersSupported: 10}}
	p, err := NewPublisher("p", client, FanOut("ep1", "ep2", "ep3"))
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Publish(context.Background(), testMessage("1", "k")); err != nil {
		t.Fatal(err)
	}
	if client.count() != 3 {
		t.Fatalf("published = %d, want 3", client.count())
	}
}

func TestPublisherRouterDeterministic(t *testing.T) {
	client := &recordingPublisherClient{policy: MessagePublisherClientPolicy{MaxHeadersSupported: 10}}
	p, err := NewPublisher("p", client, Router("ep1", "ep2", "ep3"))
	if err != nil {
		t.Fatal(err)
	}

	// same key always routes to the same endpoint
	for i := 0; i < 5; i++ {
		if err := p.Publish(context.Background(), testMessage(MessageID(string(rune('a'+i))), "stable-key")); err != nil {
			t.Fatal(err)
		}
	}
	eps := client.endpoints()
	for _, e := range eps {
		if e != eps[0] {
			t.Fatalf("same key routed to different endpoints: %v", eps)
		}
	}
}

func TestPublisherRouterSingleEndpoint(t *testing.T) {
	client := &recordingPublisherClient{policy: MessagePublisherClientPolicy{MaxHeadersSupported: 10}}
	p, err := NewPublisher("p", client, Router("only"))
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Publish(context.Background(), testMessage("1", "k")); err != nil {
		t.Fatal(err)
	}
	if client.endpoints()[0] != "only" {
		t.Fatalf("routed to %v, want only", client.endpoints())
	}
}

func TestPublisherMessageMiddleware(t *testing.T) {
	client := &recordingPublisherClient{policy: MessagePublisherClientPolicy{MaxHeadersSupported: 10}}
	mw, _ := DefaultHeadersMessageMiddleware(NewMessageHeaders(MessageHeader{Name: "d", Value: "1"}))
	p, err := NewPublisher("p", client, Direct("ep1"), WithMessageMiddleware(mw))
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Publish(context.Background(), testMessage("1", "k")); err != nil {
		t.Fatal(err)
	}
	client.mu.Lock()
	published := client.published[0].msg
	client.mu.Unlock()
	if _, ok := published.Headers.Get("d"); !ok {
		t.Fatalf("default header not applied: %+v", published.Headers)
	}
}

func TestPublisherValidation(t *testing.T) {
	client := &recordingPublisherClient{policy: MessagePublisherClientPolicy{MaxHeadersSupported: 10}}

	if _, err := NewPublisher("p", nil, Direct("ep")); err == nil {
		t.Fatal("nil client must fail")
	}
	if _, err := NewPublisher("p", client, FanOut()); err == nil {
		t.Fatal("empty fanout endpoints must fail")
	}
	if _, err := NewPublisher("p", client, FanOut("a", "a")); err == nil {
		t.Fatal("duplicate endpoints must fail")
	}
}
