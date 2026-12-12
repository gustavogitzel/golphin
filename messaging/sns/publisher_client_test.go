package sns

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/sns"

	"github.com/gustavogitzel/golphin/messaging"
)

type fakePublishAPI struct {
	captured *sns.PublishInput
	err      error
	called   bool
}

func (f *fakePublishAPI) Publish(_ context.Context, params *sns.PublishInput, _ ...func(*sns.Options)) (*sns.PublishOutput, error) {
	f.called = true
	f.captured = params
	return &sns.PublishOutput{}, f.err
}

func TestPolicyReportsSNSHeaderLimit(t *testing.T) {
	client := NewSNSMessagePublisherClient(&fakePublishAPI{})
	if got := client.Policy().MaxHeadersSupported; got != 10 {
		t.Fatalf("MaxHeadersSupported = %d, want 10", got)
	}
}

func TestPublishBuildsInput(t *testing.T) {
	api := &fakePublishAPI{}
	client := NewSNSMessagePublisherClient(api)

	ref := messaging.NewSimpleMessageReference(messaging.MessageID("msg-id"), messaging.MessageKey("msg-key"))
	headers := messaging.NewMessageHeaders(
		messaging.MessageHeader{Name: "trace", Value: "abc"},
		messaging.MessageHeader{Name: "type", Value: "order"},
	)
	msg := messaging.Message{
		Ref:       ref,
		Payload:   []byte("hello"),
		Headers:   headers,
		Timestamp: time.Now(),
	}
	endpoint := messaging.Endpoint("arn:aws:sns:us-east-1:123456789012:my-topic")

	if err := client.Publish(context.Background(), msg, endpoint); err != nil {
		t.Fatalf("Publish() error = %v", err)
	}

	if !api.called {
		t.Fatal("Publish() did not call the SNS client")
	}
	in := api.captured

	if got := awsStringValue(in.TopicArn); got != "arn:aws:sns:us-east-1:123456789012:my-topic" {
		t.Fatalf("TopicArn = %q, want endpoint", got)
	}
	if got := awsStringValue(in.Message); got != "hello" {
		t.Fatalf("Message = %q, want payload string", got)
	}

	if in.MessageAttributes == nil || len(in.MessageAttributes) != 2 {
		t.Fatalf("MessageAttributes len = %d, want 2", len(in.MessageAttributes))
	}
	for name, want := range map[string]string{"trace": "abc", "type": "order"} {
		attr, ok := in.MessageAttributes[name]
		if !ok {
			t.Fatalf("MessageAttributes missing %q", name)
		}
		if got := awsStringValue(attr.DataType); got != "String" {
			t.Fatalf("MessageAttributes[%q].DataType = %q, want String", name, got)
		}
		if got := awsStringValue(attr.StringValue); got != want {
			t.Fatalf("MessageAttributes[%q].StringValue = %q, want %q", name, got, want)
		}
	}

	if in.MessageGroupId != nil {
		t.Fatalf("MessageGroupId = %q, want nil for standard topic", awsStringValue(in.MessageGroupId))
	}
	if in.MessageDeduplicationId != nil {
		t.Fatalf("MessageDeduplicationId = %q, want nil for standard topic", awsStringValue(in.MessageDeduplicationId))
	}
}

func TestPublishFIFOSetsGroupAndDeduplicationIDs(t *testing.T) {
	api := &fakePublishAPI{}
	client := NewSNSMessagePublisherClient(api)

	ref := messaging.NewSimpleMessageReference(messaging.MessageID("dedup-1"), messaging.MessageKey("group-1"))
	msg := messaging.Message{Ref: ref, Payload: []byte("x")}
	endpoint := messaging.Endpoint("arn:aws:sns:us-east-1:123456789012:my-topic.fifo")

	if err := client.Publish(context.Background(), msg, endpoint); err != nil {
		t.Fatalf("Publish() error = %v", err)
	}

	in := api.captured
	if got := awsStringValue(in.MessageGroupId); got != "group-1" {
		t.Fatalf("MessageGroupId = %q, want group-1", got)
	}
	if got := awsStringValue(in.MessageDeduplicationId); got != "dedup-1" {
		t.Fatalf("MessageDeduplicationId = %q, want dedup-1", got)
	}
}

func TestPublishPropagatesError(t *testing.T) {
	want := errors.New("boom")
	api := &fakePublishAPI{err: want}
	client := NewSNSMessagePublisherClient(api)

	msg := messaging.Message{
		Ref:     messaging.NewSimpleMessageReference("id", "key"),
		Payload: []byte("x"),
	}
	if err := client.Publish(context.Background(), msg, messaging.Endpoint("arn")); err != want {
		t.Fatalf("Publish() error = %v, want %v", err, want)
	}
}

func TestCloseReturnsNil(t *testing.T) {
	client := NewSNSMessagePublisherClient(&fakePublishAPI{})
	if err := client.Close(); err != nil {
		t.Fatalf("Close() error = %v, want nil", err)
	}
}

func awsStringValue(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}
