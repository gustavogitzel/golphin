package kafka

import (
	"context"
	"sync"
	"time"

	ckafka "github.com/confluentinc/confluent-kafka-go/v2/kafka"

	"github.com/gustavogitzel/golphin/messaging"
)

// CreateProducerFunc creates a producer. It is wrapped by the client factory
// middlewares.
type CreateProducerFunc func() (Producer, error)

// CreateConsumerFunc creates a consumer. It is wrapped by the client factory
// middlewares.
type CreateConsumerFunc func() (Consumer, error)

// KafkaClientFactoryMiddleware wraps producer/consumer creation (e.g. to wrap
// them with metrics). Nil fields are no-ops.
type KafkaClientFactoryMiddleware struct {
	CreateProducer func(next CreateProducerFunc) CreateProducerFunc
	CreateConsumer func(next CreateConsumerFunc) CreateConsumerFunc
}

// PartitionFunc is the execution function wrapped by the consumer client
// middlewares (assign/revoke/resume/pause partitions).
type PartitionFunc func()

// KafkaMessageConsumerClientMiddleware wraps partition assign/revoke/resume/pause
// (e.g. to report partition gauges). Nil fields are no-ops.
type KafkaMessageConsumerClientMiddleware struct {
	AssignPartitions func(workerID messaging.WorkerID, partitions []ckafka.TopicPartition, next PartitionFunc) PartitionFunc
	RevokePartitions func(workerID messaging.WorkerID, partitions []ckafka.TopicPartition, next PartitionFunc) PartitionFunc
	ResumePartitions func(workerID messaging.WorkerID, partitions []ckafka.TopicPartition, next PartitionFunc) PartitionFunc
	PausePartitions  func(workerID messaging.WorkerID, partitions []ckafka.TopicPartition, next PartitionFunc) PartitionFunc
}

// NodeValidateFunc validates a single broker node.
type NodeValidateFunc func(ctx context.Context) error

// KafkaNodeValidatorMiddleware wraps the validation of a broker node.
type KafkaNodeValidatorMiddleware func(node ckafka.Node, next NodeValidateFunc) NodeValidateFunc

// NewCachedKafkaNodeValidatorMiddleware builds a node-validation middleware that
// caches successful validations for a TTL.
// Note: here a fixed TTL is used for
// determinism.
func NewCachedKafkaNodeValidatorMiddleware(ttl time.Duration) KafkaNodeValidatorMiddleware {
	var mu sync.Mutex
	cache := make(map[int]time.Time)
	return func(node ckafka.Node, next NodeValidateFunc) NodeValidateFunc {
		return func(ctx context.Context) error {
			mu.Lock()
			expiry, ok := cache[node.ID]
			mu.Unlock()
			if ok && time.Now().Before(expiry) {
				return nil
			}

			if err := next(ctx); err != nil {
				return err
			}

			mu.Lock()
			cache[node.ID] = time.Now().Add(ttl)
			mu.Unlock()
			return nil
		}
	}
}
