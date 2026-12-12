package kafka

import (
	"testing"
	"time"

	ckafka "github.com/confluentinc/confluent-kafka-go/v2/kafka"

	"github.com/gustavogitzel/golphin/messaging"
)

func TestNewKafkaMessageReferenceID(t *testing.T) {
	now := time.Now()
	record := ckafka.Message{
		TopicPartition: tp("orders", 3, 42),
		Key:            []byte("k1"),
		Value:          []byte("payload"),
		Timestamp:      now,
	}
	ref := NewKafkaMessageReference(record, now)

	if ref.ID() != messaging.MessageID("orders:3:42") {
		t.Fatalf("id = %q, want orders:3:42", ref.ID())
	}
	if ref.Key() != messaging.MessageKey("k1") {
		t.Fatalf("key = %q, want k1", ref.Key())
	}
	if ref.Offset() != 42 {
		t.Fatalf("offset = %d, want 42", ref.Offset())
	}
}

func TestNewKafkaMessageReferenceKeyFallbackToID(t *testing.T) {
	now := time.Now()
	record := ckafka.Message{
		TopicPartition: tp("orders", 0, 7),
	}
	ref := NewKafkaMessageReference(record, now)

	if ref.Key() != messaging.MessageKey("orders:0:7") {
		t.Fatalf("key = %q, want fallback to id", ref.Key())
	}
}

func TestKafkaMessageReferenceLess(t *testing.T) {
	now := time.Now()
	a := testRef("orders", 0, 5, now)
	b := testRef("orders", 0, 9, now)
	c := testRef("orders", 1, 0, now)
	d := testRef("payments", 0, 0, now)

	if !a.Less(b) {
		t.Fatal("a should be less than b (offset)")
	}
	if !b.Less(c) {
		t.Fatal("b should be less than c (partition)")
	}
	if !c.Less(d) {
		t.Fatal("c should be less than d (topic)")
	}
	if d.Less(a) {
		t.Fatal("d should not be less than a")
	}
}

func TestToMessage(t *testing.T) {
	now := time.Now()
	record := &ckafka.Message{
		TopicPartition: tp("orders", 1, 10),
		Key:            []byte("k"),
		Value:          []byte("payload"),
		Timestamp:      now,
		Headers: []ckafka.Header{
			{Key: "a", Value: []byte("1")},
			{Key: "bad", Value: []byte{0xff, 0xfe}}, // invalid UTF-8 → dropped
		},
	}

	msg := toMessage(record, now)

	if !msg.Timestamp.Equal(now) {
		t.Fatalf("timestamp = %v, want %v", msg.Timestamp, now)
	}
	if string(msg.Payload) != "payload" {
		t.Fatalf("payload = %q, want payload", msg.Payload)
	}
	if msg.Headers.Len() != 1 {
		t.Fatalf("headers len = %d, want 1", msg.Headers.Len())
	}
	if v, ok := msg.Headers.Get("a"); !ok || v.Value != "1" {
		t.Fatalf("header a = %+v, want 1", v)
	}
	if _, ok := msg.Headers.Get("bad"); ok {
		t.Fatal("header 'bad' should be dropped (invalid UTF-8)")
	}
	if _, ok := msg.Ref.(KafkaMessageReference); !ok {
		t.Fatalf("ref type = %T, want KafkaMessageReference", msg.Ref)
	}
}
