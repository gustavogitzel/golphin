package kafka

import (
	"context"
	"errors"
	"testing"
	"time"

	ckafka "github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

func TestCachedKafkaNodeValidatorMiddleware(t *testing.T) {
	calls := 0
	base := NodeValidateFunc(func(context.Context) error {
		calls++
		return nil
	})

	mw := NewCachedKafkaNodeValidatorMiddleware(time.Hour)
	wrapped := mw(ckafka.Node{ID: 1}, base)

	if err := wrapped(context.Background()); err != nil {
		t.Fatalf("first call: %v", err)
	}
	if err := wrapped(context.Background()); err != nil {
		t.Fatalf("second call: %v", err)
	}
	if calls != 1 {
		t.Fatalf("calls = %d, want 1 (cached)", calls)
	}
}

func TestCachedKafkaNodeValidatorMiddlewareErrorNotCached(t *testing.T) {
	calls := 0
	base := NodeValidateFunc(func(context.Context) error {
		calls++
		return errors.New("boom")
	})

	mw := NewCachedKafkaNodeValidatorMiddleware(time.Hour)
	wrapped := mw(ckafka.Node{ID: 1}, base)

	_ = wrapped(context.Background())
	_ = wrapped(context.Background())
	if calls != 2 {
		t.Fatalf("calls = %d, want 2 (errors are not cached)", calls)
	}
}
