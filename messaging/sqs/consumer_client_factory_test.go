package sqs

import (
	"context"
	"testing"
)

func TestPolicy(t *testing.T) {
	f := NewSQSMessageConsumerClientFactory(&fakeSQSAPI{})
	p := f.Policy()
	if p.MaxPollSize != 10 || p.MaxCommitSize != 10 {
		t.Fatalf("max sizes = %d/%d, want 10/10", p.MaxPollSize, p.MaxCommitSize)
	}
	if p.MinPollTimeout != 0 || p.MinCommitInterval != 0 {
		t.Fatalf("min values = %v/%v, want 0/0", p.MinPollTimeout, p.MinCommitInterval)
	}
	if !p.AllowParallelCommit {
		t.Fatalf("AllowParallelCommit = false, want true")
	}
}

func TestFactoryCreate(t *testing.T) {
	f := NewSQSMessageConsumerClientFactory(&fakeSQSAPI{})
	sub := newStubSubscriber()

	created, err := f.Create(context.Background(), sub, "w1")
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	c, ok := created.(*SQSMessageConsumerClient)
	if !ok {
		t.Fatalf("create type = %T, want *SQSMessageConsumerClient", created)
	}
	if c.queueURL != string(sub.endpoint) {
		t.Fatalf("queueURL = %q, want %q", c.queueURL, sub.endpoint)
	}
}
