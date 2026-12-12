package logging

import (
	"context"
	"errors"
	"testing"

	ckafka "github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

type logEntry struct {
	level string
	msg   string
}

type recordingLogger struct {
	entries []logEntry
}

func (l *recordingLogger) Debug(msg string, _ ...any) {
	l.entries = append(l.entries, logEntry{"debug", msg})
}
func (l *recordingLogger) Info(msg string, _ ...any) {
	l.entries = append(l.entries, logEntry{"info", msg})
}
func (l *recordingLogger) Warn(msg string, _ ...any) {
	l.entries = append(l.entries, logEntry{"warn", msg})
}
func (l *recordingLogger) Error(msg string, _ ...any) {
	l.entries = append(l.entries, logEntry{"error", msg})
}

func (l *recordingLogger) DebugContext(_ context.Context, msg string, args ...any) {
	l.Debug(msg, args...)
}
func (l *recordingLogger) InfoContext(_ context.Context, msg string, args ...any) {
	l.Info(msg, args...)
}
func (l *recordingLogger) WarnContext(_ context.Context, msg string, args ...any) {
	l.Warn(msg, args...)
}
func (l *recordingLogger) ErrorContext(_ context.Context, msg string, args ...any) {
	l.Error(msg, args...)
}

func (l *recordingLogger) count(level string) int {
	n := 0
	for _, e := range l.entries {
		if e.level == level {
			n++
		}
	}
	return n
}

func tp(topic string, partition int32) ckafka.TopicPartition {
	t := topic
	return ckafka.TopicPartition{Topic: &t, Partition: partition}
}

func TestLoggingKafkaMessageConsumerClientMiddlewareAssign(t *testing.T) {
	logger := &recordingLogger{}
	d := LoggingKafkaMessageConsumerClientMiddleware(logger)

	called := false
	wrapped := d.AssignPartitions("w1", []ckafka.TopicPartition{tp("orders", 0)}, func() { called = true })
	wrapped()

	if !called {
		t.Fatal("next must be called")
	}
	if logger.count("info") != 1 {
		t.Fatalf("info entries = %d, want 1", logger.count("info"))
	}
}

func TestLoggingKafkaMessageConsumerClientMiddlewarePause(t *testing.T) {
	logger := &recordingLogger{}
	d := LoggingKafkaMessageConsumerClientMiddleware(logger)

	wrapped := d.PausePartitions("w1", []ckafka.TopicPartition{tp("orders", 0)}, func() {})
	wrapped()

	if logger.count("warn") != 1 {
		t.Fatalf("warn entries = %d, want 1 (pause logs at warn)", logger.count("warn"))
	}
}

func TestLoggingKafkaNodeValidatorMiddlewareSuccess(t *testing.T) {
	logger := &recordingLogger{}
	mw := LoggingKafkaNodeValidatorMiddleware(logger)

	wrapped := mw(ckafka.Node{ID: 1}, func(context.Context) error { return nil })
	if err := wrapped(context.Background()); err != nil {
		t.Fatalf("validate: %v", err)
	}
	if logger.count("debug") != 2 {
		t.Fatalf("debug entries = %d, want 2", logger.count("debug"))
	}
}

func TestLoggingKafkaNodeValidatorMiddlewareFailed(t *testing.T) {
	logger := &recordingLogger{}
	mw := LoggingKafkaNodeValidatorMiddleware(logger)

	wrapped := mw(ckafka.Node{ID: 1}, func(context.Context) error { return errors.New("boom") })
	if err := wrapped(context.Background()); err == nil {
		t.Fatal("expected error")
	}
	if logger.count("error") != 1 {
		t.Fatalf("error entries = %d, want 1", logger.count("error"))
	}
}
