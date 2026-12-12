package kafka

import (
	"context"
	"time"

	"github.com/gustavogitzel/golphin/messaging"
)

// KafkaMessageConsumerClientFactory creates a Kafka consumer client per worker.
// It implements messaging.MessageConsumerClientFactory.
type KafkaMessageConsumerClientFactory struct {
	clientFactory KafkaClientFactory
	middlewares   []KafkaMessageConsumerClientMiddleware
}

// NewKafkaMessageConsumerClientFactory builds a consumer client factory.
func NewKafkaMessageConsumerClientFactory(clientFactory KafkaClientFactory, middlewares ...KafkaMessageConsumerClientMiddleware) *KafkaMessageConsumerClientFactory {
	return &KafkaMessageConsumerClientFactory{clientFactory: clientFactory, middlewares: middlewares}
}

// Policy reports the Kafka consumer capabilities.
func (f *KafkaMessageConsumerClientFactory) Policy() messaging.MessageConsumerClientPolicy {
	return messaging.MessageConsumerClientPolicy{
		MaxPollSize:         maxInt,
		MinPollTimeout:      time.Millisecond,
		MaxCommitSize:       maxInt,
		MinCommitInterval:   time.Millisecond,
		AllowParallelCommit: false,
	}
}

// Create builds a KafkaMessageConsumerClient for the given worker.
func (f *KafkaMessageConsumerClientFactory) Create(ctx context.Context, subscriber messaging.MessageSubscriber, workerID messaging.WorkerID) (messaging.MessageConsumerClient, error) {
	consumer, err := f.clientFactory.CreateConsumer(workerID, subscriber.PollSize())
	if err != nil {
		return nil, err
	}
	return newKafkaMessageConsumerClient(subscriber, workerID, consumer, f.clientFactory.KafkaProperties(), f.middlewares), nil
}
