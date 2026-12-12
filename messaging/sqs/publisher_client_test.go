package sqs

import (
	"context"
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"

	"github.com/gustavogitzel/golphin/messaging"
)

type fakeSendMessageAPI struct {
	sendFn    func(ctx context.Context, params *sqs.SendMessageInput, optFns ...func(*sqs.Options)) (*sqs.SendMessageOutput, error)
	lastInput *sqs.SendMessageInput
}

func (f *fakeSendMessageAPI) SendMessage(ctx context.Context, params *sqs.SendMessageInput, optFns ...func(*sqs.Options)) (*sqs.SendMessageOutput, error) {
	f.lastInput = params
	if f.sendFn != nil {
		return f.sendFn(ctx, params, optFns...)
	}
	return &sqs.SendMessageOutput{}, nil
}

func newTestMessage() messaging.Message {
	return messaging.Message{
		Ref:     messaging.NewSimpleMessageReference("id-1", "key-1"),
		Payload: []byte("hello"),
		Headers: messaging.NewMessageHeaders(
			messaging.MessageHeader{Name: "trace-id", Value: "abc"},
			messaging.MessageHeader{Name: "attempt", Value: "3"},
		),
	}
}

func TestPublisherPublish(t *testing.T) {
	api := &fakeSendMessageAPI{}
	client := NewSQSMessagePublisherClient(api)
	endpoint := messaging.Endpoint("https://sqs.us-east-1.amazonaws.com/123456789012/orders")

	if err := client.Publish(context.Background(), newTestMessage(), endpoint); err != nil {
		t.Fatalf("publish: %v", err)
	}

	in := api.lastInput
	if in == nil {
		t.Fatalf("SendMessage not called")
	}
	if aws.ToString(in.QueueUrl) != string(endpoint) {
		t.Fatalf("QueueUrl = %q, want %q", aws.ToString(in.QueueUrl), endpoint)
	}
	if aws.ToString(in.MessageBody) != "hello" {
		t.Fatalf("MessageBody = %q, want %q", aws.ToString(in.MessageBody), "hello")
	}
	if len(in.MessageAttributes) != 2 {
		t.Fatalf("MessageAttributes len = %d, want 2", len(in.MessageAttributes))
	}
	for name, want := range map[string]string{"trace-id": "abc", "attempt": "3"} {
		attr, ok := in.MessageAttributes[name]
		if !ok {
			t.Fatalf("attribute %q missing", name)
		}
		if aws.ToString(attr.DataType) != "String" {
			t.Fatalf("attribute %q DataType = %q, want String", name, aws.ToString(attr.DataType))
		}
		if aws.ToString(attr.StringValue) != want {
			t.Fatalf("attribute %q StringValue = %q, want %q", name, aws.ToString(attr.StringValue), want)
		}
	}
	if in.MessageGroupId != nil || in.MessageDeduplicationId != nil {
		t.Fatalf("standard queue should not set FIFO ids")
	}
}

func TestPublisherPublishFIFO(t *testing.T) {
	api := &fakeSendMessageAPI{}
	client := NewSQSMessagePublisherClient(api)
	endpoint := messaging.Endpoint("https://sqs.us-east-1.amazonaws.com/123456789012/orders.fifo")

	if err := client.Publish(context.Background(), newTestMessage(), endpoint); err != nil {
		t.Fatalf("publish: %v", err)
	}

	in := api.lastInput
	if in == nil {
		t.Fatalf("SendMessage not called")
	}
	if aws.ToString(in.MessageGroupId) != "key-1" {
		t.Fatalf("MessageGroupId = %q, want %q", aws.ToString(in.MessageGroupId), "key-1")
	}
	if aws.ToString(in.MessageDeduplicationId) != "id-1" {
		t.Fatalf("MessageDeduplicationId = %q, want %q", aws.ToString(in.MessageDeduplicationId), "id-1")
	}
}

func TestPublisherPublishError(t *testing.T) {
	sentinel := errors.New("boom")
	api := &fakeSendMessageAPI{
		sendFn: func(ctx context.Context, params *sqs.SendMessageInput, optFns ...func(*sqs.Options)) (*sqs.SendMessageOutput, error) {
			return nil, sentinel
		},
	}
	client := NewSQSMessagePublisherClient(api)

	err := client.Publish(context.Background(), newTestMessage(), messaging.Endpoint("q"))
	if !errors.Is(err, sentinel) {
		t.Fatalf("publish error = %v, want %v", err, sentinel)
	}
}

func TestPublisherPolicy(t *testing.T) {
	client := NewSQSMessagePublisherClient(&fakeSendMessageAPI{})
	if p := client.Policy(); p.MaxHeadersSupported != 10 {
		t.Fatalf("MaxHeadersSupported = %d, want 10", p.MaxHeadersSupported)
	}
}
