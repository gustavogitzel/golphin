package kafka

import (
	"context"
	"fmt"
	"time"
	"unicode/utf8"

	ckafka "github.com/confluentinc/confluent-kafka-go/v2/kafka"

	"github.com/gustavogitzel/golphin/messaging"
)

// toMessage converts a consumed Kafka message into a messaging.Message.
func toMessage(record *ckafka.Message, polledOn time.Time) messaging.Message {
	headers := make([]messaging.MessageHeader, 0, len(record.Headers))
	for _, h := range record.Headers {
		if h.Key == "" || !utf8.Valid(h.Value) {
			continue
		}
		headers = append(headers, messaging.MessageHeader{Name: h.Key, Value: string(h.Value)})
	}
	return messaging.Message{
		Ref:       NewKafkaMessageReference(*record, polledOn),
		Payload:   record.Value,
		Headers:   messaging.NewMessageHeaders(headers...),
		Timestamp: record.Timestamp,
	}
}

// sendAndAwait publishes a message and waits for its delivery report, returning
// the delivery error (or ctx.Err() if ctx is cancelled first).
func sendAndAwait(ctx context.Context, p Producer, msg *ckafka.Message) error {
	deliveryChan := make(chan ckafka.Event, 1)
	if err := p.Produce(msg, deliveryChan); err != nil {
		return err
	}
	select {
	case e := <-deliveryChan:
		m, ok := e.(*ckafka.Message)
		if !ok {
			return fmt.Errorf("unexpected delivery event type %T", e)
		}
		return m.TopicPartition.Error
	case <-ctx.Done():
		return ctx.Err()
	}
}
