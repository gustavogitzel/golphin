package kafka

import (
	"strconv"
	"time"

	ckafka "github.com/confluentinc/confluent-kafka-go/v2/kafka"

	"github.com/gustavogitzel/golphin/messaging"
)

// KafkaMessageReference is the Kafka-specific MessageReference: it carries the
// topic partition, offset and poll time so the consumer can validate and
// commit it.
type KafkaMessageReference struct {
	id             messaging.MessageID
	key            messaging.MessageKey
	topicPartition ckafka.TopicPartition
	offset         int64
	polledOn       time.Time
}

// NewKafkaMessageReference builds a reference from a consumed record. When the
// record has no key, the id is used as the key (matching the expected behavior).
func NewKafkaMessageReference(record ckafka.Message, polledOn time.Time) KafkaMessageReference {
	id := topicString(record.TopicPartition) + ":" + strconv.FormatInt(int64(record.TopicPartition.Partition), 10) + ":" + strconv.FormatInt(int64(record.TopicPartition.Offset), 10)
	key := record.Key
	if len(key) == 0 {
		key = []byte(id)
	}
	return KafkaMessageReference{
		id:             messaging.MessageID(id),
		key:            messaging.MessageKey(key),
		topicPartition: record.TopicPartition,
		offset:         int64(record.TopicPartition.Offset),
		polledOn:       polledOn,
	}
}

func topicString(tp ckafka.TopicPartition) string {
	if tp.Topic == nil {
		return ""
	}
	return *tp.Topic
}

func (r KafkaMessageReference) ID() messaging.MessageID { return r.id }
func (r KafkaMessageReference) Key() messaging.MessageKey {
	return r.key
}

// TopicPartition returns the underlying topic partition.
func (r KafkaMessageReference) TopicPartition() ckafka.TopicPartition { return r.topicPartition }

// Offset returns the record offset.
func (r KafkaMessageReference) Offset() int64 { return r.offset }

// PolledOn returns when the record was polled.
func (r KafkaMessageReference) PolledOn() time.Time { return r.polledOn }

// Less orders references by topic, then partition, then offset. It is used to
// commit contiguous offsets.
func (r KafkaMessageReference) Less(other KafkaMessageReference) bool {
	rt, ot := topicString(r.topicPartition), topicString(other.topicPartition)
	if rt != ot {
		return rt < ot
	}
	if r.topicPartition.Partition != other.topicPartition.Partition {
		return r.topicPartition.Partition < other.topicPartition.Partition
	}
	return r.offset < other.offset
}

// toKafkaMessageReference casts a MessageReference, failing if it is not a
// KafkaMessageReference.
func toKafkaMessageReference(ref messaging.MessageReference) (KafkaMessageReference, bool) {
	k, ok := ref.(KafkaMessageReference)
	return k, ok
}
