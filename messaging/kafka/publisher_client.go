package kafka

import (
	"context"

	ckafka "github.com/confluentinc/confluent-kafka-go/v2/kafka"

	"github.com/gustavogitzel/golphin/messaging"
)

// maxInt is the largest int value (used to report unlimited header support).
const maxInt = int(^uint(0) >> 1)

// KafkaMessagePublisherClient publishes messages to Kafka. It implements
// messaging.MessagePublisherClient.
type KafkaMessagePublisherClient struct {
	producer Producer
}

// NewKafkaMessagePublisherClient builds a publisher client from a client
// factory.
func NewKafkaMessagePublisherClient(factory KafkaClientFactory) (*KafkaMessagePublisherClient, error) {
	producer, err := factory.CreateProducer()
	if err != nil {
		return nil, err
	}
	return &KafkaMessagePublisherClient{producer: producer}, nil
}

// Policy reports unlimited header support.
func (c *KafkaMessagePublisherClient) Policy() messaging.MessagePublisherClientPolicy {
	return messaging.MessagePublisherClientPolicy{MaxHeadersSupported: maxInt}
}

// Publish sends the message to the endpoint topic and awaits delivery.
func (c *KafkaMessagePublisherClient) Publish(ctx context.Context, msg messaging.Message, endpoint messaging.Endpoint) error {
	topic := endpoint.String()

	headers := make([]ckafka.Header, 0, msg.Headers.Len())
	for _, h := range msg.Headers.ToMap() {
		headers = append(headers, ckafka.Header{Key: h.Name, Value: []byte(h.Value)})
	}

	record := &ckafka.Message{
		TopicPartition: ckafka.TopicPartition{Topic: &topic, Partition: ckafka.PartitionAny},
		Key:            []byte(msg.Ref.Key().String()),
		Value:          msg.Payload,
		Headers:        headers,
	}
	return sendAndAwait(ctx, c.producer, record)
}

// Close closes the producer.
func (c *KafkaMessagePublisherClient) Close() error {
	c.producer.Close()
	return nil
}
