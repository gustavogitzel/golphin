package sqs

import (
	"context"

	"github.com/gustavogitzel/golphin/messaging"
)

// SQSMessageConsumerClientFactory creates an SQS consumer client per worker. It
// implements messaging.MessageConsumerClientFactory.
type SQSMessageConsumerClientFactory struct {
	client SQSAPI
}

// NewSQSMessageConsumerClientFactory builds a consumer client factory.
func NewSQSMessageConsumerClientFactory(client SQSAPI) *SQSMessageConsumerClientFactory {
	return &SQSMessageConsumerClientFactory{client: client}
}

// Policy reports the SQS consumer capabilities.
func (f *SQSMessageConsumerClientFactory) Policy() messaging.MessageConsumerClientPolicy {
	return messaging.MessageConsumerClientPolicy{
		MaxPollSize:         10,
		MinPollTimeout:      0,
		MaxCommitSize:       10,
		MinCommitInterval:   0,
		AllowParallelCommit: true,
	}
}

// Create builds an SQSMessageConsumerClient for the given worker.
func (f *SQSMessageConsumerClientFactory) Create(ctx context.Context, subscriber messaging.MessageSubscriber, workerID messaging.WorkerID) (messaging.MessageConsumerClient, error) {
	return newSQSMessageConsumerClient(subscriber, workerID, f.client, subscriber.Endpoint().String()), nil
}
