package sqs

import (
	"context"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"

	"github.com/gustavogitzel/golphin/backoff"
	"github.com/gustavogitzel/golphin/messaging"
)

type stubSubscriber struct {
	endpoint    messaging.Endpoint
	pollSize    int
	pollTimeout backoff.Backoff
}

func (s *stubSubscriber) ID() messaging.MessageSubscriberID { return "sub" }
func (s *stubSubscriber) Endpoint() messaging.Endpoint      { return s.endpoint }
func (s *stubSubscriber) Workers() int                      { return 1 }
func (s *stubSubscriber) StopTimeout() backoff.Backoff      { return nil }
func (s *stubSubscriber) ProcessTimeout() backoff.Backoff   { return nil }
func (s *stubSubscriber) PollTimeout() backoff.Backoff      { return s.pollTimeout }
func (s *stubSubscriber) PollSize() int                     { return s.pollSize }
func (s *stubSubscriber) BufferSize() int                   { return 10 }
func (s *stubSubscriber) MaxConcurrency() int               { return 1 }
func (s *stubSubscriber) CommitInterval() backoff.Backoff   { return backoff.Fixed(time.Millisecond) }
func (s *stubSubscriber) IgnoreOrdering() bool              { return false }
func (s *stubSubscriber) Handler() messaging.MessageConsumerHandler {
	return nil
}
func (s *stubSubscriber) ErrorHandlerRegistry() messaging.MessageErrorHandlerRegistry {
	return nil
}
func (s *stubSubscriber) ClientFactory() messaging.MessageConsumerClientFactory { return nil }
func (s *stubSubscriber) MessageMiddlewares() []messaging.MessageMiddleware     { return nil }
func (s *stubSubscriber) SubscriberMiddlewares() []messaging.SubscriberMiddleware {
	return nil
}

func newStubSubscriber() *stubSubscriber {
	return &stubSubscriber{
		endpoint:    "https://sqs.us-east-1.amazonaws.com/123456789012/orders",
		pollSize:    10,
		pollTimeout: backoff.Fixed(5 * time.Second),
	}
}

type fakeSQSAPI struct {
	receiveFn func(ctx context.Context, params *sqs.ReceiveMessageInput, optFns ...func(*sqs.Options)) (*sqs.ReceiveMessageOutput, error)
	deleteFn  func(ctx context.Context, params *sqs.DeleteMessageInput, optFns ...func(*sqs.Options)) (*sqs.DeleteMessageOutput, error)
	batchFn   func(ctx context.Context, params *sqs.DeleteMessageBatchInput, optFns ...func(*sqs.Options)) (*sqs.DeleteMessageBatchOutput, error)

	lastReceiveInput *sqs.ReceiveMessageInput
	lastDeleteInput  *sqs.DeleteMessageInput
	lastBatchInput   *sqs.DeleteMessageBatchInput
}

func (f *fakeSQSAPI) ReceiveMessage(ctx context.Context, params *sqs.ReceiveMessageInput, optFns ...func(*sqs.Options)) (*sqs.ReceiveMessageOutput, error) {
	f.lastReceiveInput = params
	if f.receiveFn != nil {
		return f.receiveFn(ctx, params, optFns...)
	}
	return &sqs.ReceiveMessageOutput{}, nil
}

func (f *fakeSQSAPI) DeleteMessage(ctx context.Context, params *sqs.DeleteMessageInput, optFns ...func(*sqs.Options)) (*sqs.DeleteMessageOutput, error) {
	f.lastDeleteInput = params
	if f.deleteFn != nil {
		return f.deleteFn(ctx, params, optFns...)
	}
	return &sqs.DeleteMessageOutput{}, nil
}

func (f *fakeSQSAPI) DeleteMessageBatch(ctx context.Context, params *sqs.DeleteMessageBatchInput, optFns ...func(*sqs.Options)) (*sqs.DeleteMessageBatchOutput, error) {
	f.lastBatchInput = params
	if f.batchFn != nil {
		return f.batchFn(ctx, params, optFns...)
	}
	return &sqs.DeleteMessageBatchOutput{}, nil
}

func TestPollMapsMessages(t *testing.T) {
	api := &fakeSQSAPI{
		receiveFn: func(ctx context.Context, params *sqs.ReceiveMessageInput, optFns ...func(*sqs.Options)) (*sqs.ReceiveMessageOutput, error) {
			return &sqs.ReceiveMessageOutput{
				Messages: []types.Message{
					{
						MessageId:     aws.String("msg-1"),
						ReceiptHandle: aws.String("receipt-1"),
						Body:          aws.String("hello"),
						MessageAttributes: map[string]types.MessageAttributeValue{
							"trace-id": {DataType: aws.String("String"), StringValue: aws.String("abc")},
							"attempt":  {DataType: aws.String("Number"), StringValue: aws.String("3")},
						},
					},
				},
			}, nil
		},
	}

	client := newSQSMessageConsumerClient(newStubSubscriber(), "w1", api, "https://sqs.us-east-1.amazonaws.com/123456789012/orders")

	got, err := client.Poll(context.Background())
	if err != nil {
		t.Fatalf("poll: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("len(messages) = %d, want 1", len(got))
	}

	m := got[0]
	if string(m.Payload) != "hello" {
		t.Fatalf("payload = %q, want %q", m.Payload, "hello")
	}

	ref, ok := m.Ref.(SQSMessageReference)
	if !ok {
		t.Fatalf("ref type = %T, want SQSMessageReference", m.Ref)
	}
	if ref.ID() != messaging.MessageID("msg-1") {
		t.Fatalf("ref id = %q, want %q", ref.ID(), "msg-1")
	}
	if ref.Key() != messaging.MessageKey("msg-1") {
		t.Fatalf("ref key = %q, want fallback to id %q", ref.Key(), "msg-1")
	}
	if ref.ReceiptHandle() != "receipt-1" {
		t.Fatalf("receipt handle = %q, want %q", ref.ReceiptHandle(), "receipt-1")
	}

	if m.Headers.Len() != 1 {
		t.Fatalf("headers len = %d, want 1", m.Headers.Len())
	}
	if h, ok := m.Headers.Get("trace-id"); !ok || h.Value != "abc" {
		t.Fatalf("trace-id header = %v, want {trace-id abc}", h)
	}
	if _, ok := m.Headers.Get("attempt"); ok {
		t.Fatalf("number attribute should be skipped")
	}
}

func TestPollCapsMaxAndWait(t *testing.T) {
	api := &fakeSQSAPI{}
	sub := newStubSubscriber()
	sub.pollSize = 50
	sub.pollTimeout = backoff.Fixed(30 * time.Second)

	client := newSQSMessageConsumerClient(sub, "w1", api, "q")

	if _, err := client.Poll(context.Background()); err != nil {
		t.Fatalf("poll: %v", err)
	}

	in := api.lastReceiveInput
	if in.MaxNumberOfMessages != 10 {
		t.Fatalf("MaxNumberOfMessages = %d, want 10", in.MaxNumberOfMessages)
	}
	if in.WaitTimeSeconds != 20 {
		t.Fatalf("WaitTimeSeconds = %d, want 20", in.WaitTimeSeconds)
	}
	if aws.ToString(in.QueueUrl) != "q" {
		t.Fatalf("QueueUrl = %q, want %q", aws.ToString(in.QueueUrl), "q")
	}
	if len(in.MessageAttributeNames) != 1 || in.MessageAttributeNames[0] != "All" {
		t.Fatalf("MessageAttributeNames = %v, want [All]", in.MessageAttributeNames)
	}
}

func TestPollAborted(t *testing.T) {
	api := &fakeSQSAPI{}
	client := newSQSMessageConsumerClient(newStubSubscriber(), "w1", api, "q")
	_ = client.Abort(context.Background())

	got, err := client.Poll(context.Background())
	if err != nil {
		t.Fatalf("poll: %v", err)
	}
	if got != nil {
		t.Fatalf("poll after abort = %v, want nil", got)
	}
	if api.lastReceiveInput != nil {
		t.Fatalf("ReceiveMessage should not be called after abort")
	}
}

func TestCommitSingle(t *testing.T) {
	api := &fakeSQSAPI{}
	client := newSQSMessageConsumerClient(newStubSubscriber(), "w1", api, "q")

	ref := NewSQSMessageReference("msg-1", "", "receipt-1", time.Now())
	result, err := client.Commit(context.Background(), []messaging.MessageReference{ref})
	if err != nil {
		t.Fatalf("commit: %v", err)
	}
	if len(result.Successful) != 1 {
		t.Fatalf("successful = %d, want 1", len(result.Successful))
	}
	if len(result.Failed) != 0 {
		t.Fatalf("failed = %d, want 0", len(result.Failed))
	}
	if api.lastDeleteInput == nil {
		t.Fatalf("DeleteMessage not called")
	}
	if aws.ToString(api.lastDeleteInput.ReceiptHandle) != "receipt-1" {
		t.Fatalf("receipt handle = %q, want receipt-1", aws.ToString(api.lastDeleteInput.ReceiptHandle))
	}
	if aws.ToString(api.lastDeleteInput.QueueUrl) != "q" {
		t.Fatalf("queue url = %q, want q", aws.ToString(api.lastDeleteInput.QueueUrl))
	}
	if api.lastBatchInput != nil {
		t.Fatalf("DeleteMessageBatch should not be called for single ref")
	}
}

func TestCommitBatch(t *testing.T) {
	api := &fakeSQSAPI{
		batchFn: func(ctx context.Context, params *sqs.DeleteMessageBatchInput, optFns ...func(*sqs.Options)) (*sqs.DeleteMessageBatchOutput, error) {
			return &sqs.DeleteMessageBatchOutput{
				Successful: []types.DeleteMessageBatchResultEntry{
					{Id: aws.String("0")},
					{Id: aws.String("1")},
				},
			}, nil
		},
	}
	client := newSQSMessageConsumerClient(newStubSubscriber(), "w1", api, "q")

	now := time.Now()
	refs := []messaging.MessageReference{
		NewSQSMessageReference("msg-1", "", "receipt-1", now),
		NewSQSMessageReference("msg-2", "", "receipt-2", now),
	}
	result, err := client.Commit(context.Background(), refs)
	if err != nil {
		t.Fatalf("commit: %v", err)
	}
	if len(result.Successful) != 2 {
		t.Fatalf("successful = %d, want 2", len(result.Successful))
	}
	if api.lastBatchInput == nil {
		t.Fatalf("DeleteMessageBatch not called")
	}
	if len(api.lastBatchInput.Entries) != 2 {
		t.Fatalf("entries = %d, want 2", len(api.lastBatchInput.Entries))
	}
	if aws.ToString(api.lastBatchInput.Entries[0].Id) != "0" || aws.ToString(api.lastBatchInput.Entries[0].ReceiptHandle) != "receipt-1" {
		t.Fatalf("entry[0] = {%q %q}, want {0 receipt-1}", aws.ToString(api.lastBatchInput.Entries[0].Id), aws.ToString(api.lastBatchInput.Entries[0].ReceiptHandle))
	}
	if aws.ToString(api.lastBatchInput.Entries[1].Id) != "1" || aws.ToString(api.lastBatchInput.Entries[1].ReceiptHandle) != "receipt-2" {
		t.Fatalf("entry[1] = {%q %q}, want {1 receipt-2}", aws.ToString(api.lastBatchInput.Entries[1].Id), aws.ToString(api.lastBatchInput.Entries[1].ReceiptHandle))
	}
}

func TestCommitBatchPartialFailure(t *testing.T) {
	api := &fakeSQSAPI{
		batchFn: func(ctx context.Context, params *sqs.DeleteMessageBatchInput, optFns ...func(*sqs.Options)) (*sqs.DeleteMessageBatchOutput, error) {
			return &sqs.DeleteMessageBatchOutput{
				Successful: []types.DeleteMessageBatchResultEntry{{Id: aws.String("0")}},
				Failed:     []types.BatchResultErrorEntry{{Id: aws.String("1"), Code: aws.String("ReceiptHandleIsInvalid"), Message: aws.String("bad")}},
			}, nil
		},
	}
	client := newSQSMessageConsumerClient(newStubSubscriber(), "w1", api, "q")

	now := time.Now()
	refs := []messaging.MessageReference{
		NewSQSMessageReference("msg-1", "", "receipt-1", now),
		NewSQSMessageReference("msg-2", "", "receipt-2", now),
	}
	result, err := client.Commit(context.Background(), refs)
	if err != nil {
		t.Fatalf("commit: %v", err)
	}
	if len(result.Successful) != 1 {
		t.Fatalf("successful = %d, want 1", len(result.Successful))
	}
	if len(result.Failed) != 1 {
		t.Fatalf("failed = %d, want 1", len(result.Failed))
	}
	if result.Failed[0].Ref.ID() != messaging.MessageID("msg-2") {
		t.Fatalf("failed ref = %q, want msg-2", result.Failed[0].Ref.ID())
	}
}

func TestCommitWrongReferenceType(t *testing.T) {
	api := &fakeSQSAPI{}
	client := newSQSMessageConsumerClient(newStubSubscriber(), "w1", api, "q")

	_, err := client.Commit(context.Background(), []messaging.MessageReference{
		messaging.NewSimpleMessageReference("id", "key"),
	})
	if err == nil {
		t.Fatalf("expected error for non-SQS reference")
	}
}

func TestHasExpiredWrongReferenceType(t *testing.T) {
	api := &fakeSQSAPI{}
	client := newSQSMessageConsumerClient(newStubSubscriber(), "w1", api, "q")

	if _, err := client.HasExpired(context.Background(), messaging.NewSimpleMessageReference("id", "key")); err == nil {
		t.Fatalf("expected error for non-SQS reference")
	}

	expired, err := client.HasExpired(context.Background(), NewSQSMessageReference("id", "", "receipt", time.Now()))
	if err != nil {
		t.Fatalf("hasExpired: %v", err)
	}
	if expired {
		t.Fatalf("hasExpired = true, want false")
	}
}
