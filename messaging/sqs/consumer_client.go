package sqs

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"

	"github.com/gustavogitzel/golphin/messaging"
)

// SQSMessageConsumerClient consumes from an SQS queue. It implements
// messaging.MessageConsumerClient.
type SQSMessageConsumerClient struct {
	subscriber messaging.MessageSubscriber
	workerID   messaging.WorkerID
	client     SQSAPI
	queueURL   string

	aborted atomic.Bool
}

func newSQSMessageConsumerClient(
	subscriber messaging.MessageSubscriber,
	workerID messaging.WorkerID,
	client SQSAPI,
	queueURL string,
) *SQSMessageConsumerClient {
	return &SQSMessageConsumerClient{
		subscriber: subscriber,
		workerID:   workerID,
		client:     client,
		queueURL:   queueURL,
	}
}

// Subscribe is a no-op: the queue is fixed by the endpoint and requires no
// subscription.
func (c *SQSMessageConsumerClient) Subscribe(ctx context.Context) error { return nil }

// Unsubscribe is a no-op: there is no subscription to tear down.
func (c *SQSMessageConsumerClient) Unsubscribe(ctx context.Context) error { return nil }

// Abort stops polling.
func (c *SQSMessageConsumerClient) Abort(ctx context.Context) error {
	c.aborted.Store(true)
	return nil
}

// HasExpired reports whether the reference is stale. SQS handles message
// expiry via the visibility timeout, not locally, so a valid reference is
// never considered expired here.
func (c *SQSMessageConsumerClient) HasExpired(ctx context.Context, ref messaging.MessageReference) (bool, error) {
	if _, ok := toSQSMessageReference(ref); !ok {
		return false, fmt.Errorf("invalid message reference type %T, expected SQSMessageReference", ref)
	}
	return false, nil
}

// Poll receives up to pollSize messages using long polling.
func (c *SQSMessageConsumerClient) Poll(ctx context.Context) ([]messaging.Message, error) {
	if c.aborted.Load() {
		return nil, nil
	}

	max := c.subscriber.PollSize()
	if max > 10 {
		max = 10
	}
	wait := waitTimeSeconds(c.subscriber.PollTimeout().InitialDelay())

	out, err := c.client.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
		QueueUrl:              aws.String(c.queueURL),
		MaxNumberOfMessages:   int32(max),
		WaitTimeSeconds:       wait,
		MessageAttributeNames: []string{"All"},
	})
	if err != nil {
		return nil, err
	}

	now := time.Now()
	messages := make([]messaging.Message, 0, len(out.Messages))
	for _, m := range out.Messages {
		messages = append(messages, toMessage(m, now))
	}
	return messages, nil
}

// Commit deletes the referenced messages, individually or in batch.
func (c *SQSMessageConsumerClient) Commit(ctx context.Context, refs []messaging.MessageReference) (messaging.MessageBatchResult, error) {
	sqsRefs := make([]SQSMessageReference, 0, len(refs))
	for _, ref := range refs {
		sref, ok := toSQSMessageReference(ref)
		if !ok {
			return messaging.MessageBatchResult{}, fmt.Errorf("invalid message reference type %T, expected SQSMessageReference", ref)
		}
		sqsRefs = append(sqsRefs, sref)
	}

	if len(sqsRefs) == 0 {
		return messaging.EmptyMessageBatchResult(), nil
	}

	if len(sqsRefs) == 1 {
		_, err := c.client.DeleteMessage(ctx, &sqs.DeleteMessageInput{
			QueueUrl:      aws.String(c.queueURL),
			ReceiptHandle: aws.String(sqsRefs[0].receiptHandle),
		})
		if err != nil {
			return messaging.MessageBatchResult{
				Failed: []messaging.MessageError{{Ref: sqsRefs[0], Err: err}},
			}, nil
		}
		successful := make([]messaging.MessageReference, 0, len(sqsRefs))
		for _, sref := range sqsRefs {
			successful = append(successful, sref)
		}
		return messaging.MessageBatchResult{Successful: successful}, nil
	}

	entries := make([]types.DeleteMessageBatchRequestEntry, 0, len(sqsRefs))
	for i, sref := range sqsRefs {
		id := strconv.Itoa(i)
		entries = append(entries, types.DeleteMessageBatchRequestEntry{
			Id:            &id,
			ReceiptHandle: aws.String(sref.receiptHandle),
		})
	}

	out, err := c.client.DeleteMessageBatch(ctx, &sqs.DeleteMessageBatchInput{
		QueueUrl: aws.String(c.queueURL),
		Entries:  entries,
	})
	if err != nil {
		failed := make([]messaging.MessageError, 0, len(sqsRefs))
		for _, sref := range sqsRefs {
			failed = append(failed, messaging.MessageError{Ref: sref, Err: err})
		}
		return messaging.MessageBatchResult{Failed: failed}, nil
	}

	successful := make(map[string]struct{}, len(out.Successful))
	for _, e := range out.Successful {
		successful[aws.ToString(e.Id)] = struct{}{}
	}
	failed := make(map[string]types.BatchResultErrorEntry, len(out.Failed))
	for _, e := range out.Failed {
		failed[aws.ToString(e.Id)] = e
	}

	result := messaging.EmptyMessageBatchResult()
	result.Successful = make([]messaging.MessageReference, 0, len(sqsRefs))
	for i, sref := range sqsRefs {
		id := strconv.Itoa(i)
		if _, ok := successful[id]; ok {
			result.Successful = append(result.Successful, sref)
			continue
		}
		if be, ok := failed[id]; ok {
			result.Failed = append(result.Failed, messaging.MessageError{
				Ref: sref,
				Err: fmt.Errorf("sqs: delete message failed: code=%s message=%s", aws.ToString(be.Code), aws.ToString(be.Message)),
			})
			continue
		}
		result.Failed = append(result.Failed, messaging.MessageError{
			Ref: sref,
			Err: errors.New("sqs: message not reported as deleted"),
		})
	}
	return result, nil
}

// Close is a no-op: the SQS client is shared and its lifecycle is owned by the
// caller.
func (c *SQSMessageConsumerClient) Close(ctx context.Context) error { return nil }

// toMessage maps an SQS message to a messaging.Message.
func toMessage(m types.Message, polledOn time.Time) messaging.Message {
	headers := make([]messaging.MessageHeader, 0, len(m.MessageAttributes))
	for name, attr := range m.MessageAttributes {
		if aws.ToString(attr.DataType) != "String" {
			continue
		}
		headers = append(headers, messaging.MessageHeader{Name: name, Value: aws.ToString(attr.StringValue)})
	}
	return messaging.Message{
		Ref:       NewSQSMessageReference(messaging.MessageID(aws.ToString(m.MessageId)), "", aws.ToString(m.ReceiptHandle), polledOn),
		Payload:   []byte(aws.ToString(m.Body)),
		Headers:   messaging.NewMessageHeaders(headers...),
		Timestamp: polledOn,
	}
}

// waitTimeSeconds converts a poll timeout into the SQS WaitTimeSeconds long
// polling value, clamped to the [0, 20] range accepted by SQS.
func waitTimeSeconds(d time.Duration) int32 {
	seconds := int32(d / time.Second)
	if seconds < 0 {
		return 0
	}
	if seconds > 20 {
		return 20
	}
	return seconds
}
