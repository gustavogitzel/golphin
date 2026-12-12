package metrics

import (
	"context"
	"errors"
	"testing"

	ckafka "github.com/confluentinc/confluent-kafka-go/v2/kafka"

	"github.com/gustavogitzel/golphin/metrics"
)

type meterEvent struct {
	kind   string // "counter", "gauge", "timer"
	name   string
	labels metrics.MetricLabels
	inc    bool
	dec    bool
}

type recordingMeter struct {
	events []meterEvent
}

func (m *recordingMeter) Counter(name, _ string, labels metrics.MetricLabels) metrics.Counter {
	return &recordingCounter{m: m, name: name, labels: labels}
}
func (m *recordingMeter) Gauge(name, _ string, labels metrics.MetricLabels) metrics.Gauge {
	return &recordingGauge{m: m, name: name, labels: labels}
}
func (m *recordingMeter) Timer(name, _ string, labels metrics.MetricLabels) metrics.Timer {
	m.events = append(m.events, meterEvent{kind: "timer", name: name, labels: labels})
	return metrics.NoopTimer{}
}

type recordingCounter struct {
	m      *recordingMeter
	name   string
	labels metrics.MetricLabels
}

func (c *recordingCounter) Inc() {
	c.m.events = append(c.m.events, meterEvent{kind: "counter", name: c.name, labels: c.labels})
}
func (c *recordingCounter) Add(float64) {}

type recordingGauge struct {
	m      *recordingMeter
	name   string
	labels metrics.MetricLabels
}

func (g *recordingGauge) Set(float64) {}
func (g *recordingGauge) Inc() {
	g.m.events = append(g.m.events, meterEvent{kind: "gauge", name: g.name, labels: g.labels, inc: true})
}
func (g *recordingGauge) Dec() {
	g.m.events = append(g.m.events, meterEvent{kind: "gauge", name: g.name, labels: g.labels, dec: true})
}

func (m *recordingMeter) names(kind string) []string {
	var out []string
	for _, e := range m.events {
		if e.kind == kind {
			out = append(out, e.name)
		}
	}
	return out
}

func contains(names []string, want string) bool {
	for _, n := range names {
		if n == want {
			return true
		}
	}
	return false
}

func tp(topic string, partition int32) ckafka.TopicPartition {
	t := topic
	return ckafka.TopicPartition{Topic: &t, Partition: partition}
}

func TestCountingKafkaNodeValidatorMiddlewareSuccess(t *testing.T) {
	meter := &recordingMeter{}
	mw := CountingKafkaNodeValidatorMiddleware(meter)

	wrapped := mw(ckafka.Node{ID: 1}, func(context.Context) error { return nil })
	if err := wrapped(context.Background()); err != nil {
		t.Fatalf("validate: %v", err)
	}

	names := meter.names("counter")
	if !contains(names, nodeValidateTotalCounter) || !contains(names, nodeValidateSuccessfulCounter) {
		t.Fatalf("counters = %v, want total and successful", names)
	}
	if contains(names, nodeValidateFailedCounter) {
		t.Fatalf("counters = %v, must not contain failed", names)
	}
}

func TestCountingKafkaNodeValidatorMiddlewareFailed(t *testing.T) {
	meter := &recordingMeter{}
	mw := CountingKafkaNodeValidatorMiddleware(meter)

	wrapped := mw(ckafka.Node{ID: 1}, func(context.Context) error { return errors.New("boom") })
	if err := wrapped(context.Background()); err == nil {
		t.Fatal("expected error")
	}

	names := meter.names("counter")
	if !contains(names, nodeValidateTotalCounter) || !contains(names, nodeValidateFailedCounter) {
		t.Fatalf("counters = %v, want total and failed", names)
	}
}

func TestTimingKafkaNodeValidatorMiddleware(t *testing.T) {
	meter := &recordingMeter{}
	mw := TimingKafkaNodeValidatorMiddleware(meter)

	wrapped := mw(ckafka.Node{ID: 1}, func(context.Context) error { return nil })
	if err := wrapped(context.Background()); err != nil {
		t.Fatalf("validate: %v", err)
	}

	if !contains(meter.names("timer"), nodeValidateTotalTimer) {
		t.Fatalf("timers = %v, want %s", meter.names("timer"), nodeValidateTotalTimer)
	}
}

func TestCountingKafkaMessageConsumerClientMiddlewareAssign(t *testing.T) {
	meter := &recordingMeter{}
	d := CountingKafkaMessageConsumerClientMiddleware(meter)

	wrapped := d.AssignPartitions("w1", []ckafka.TopicPartition{tp("orders", 0)}, func() {})
	wrapped()

	if !contains(meter.names("counter"), partitionsAssignedCounter) {
		t.Fatalf("counters = %v, want assigned", meter.names("counter"))
	}
}

func TestGaugingKafkaMessageConsumerClientMiddleware(t *testing.T) {
	meter := &recordingMeter{}
	d := GaugingKafkaMessageConsumerClientMiddleware(meter)

	d.AssignPartitions("w1", []ckafka.TopicPartition{tp("orders", 0)}, func() {})()
	d.PausePartitions("w1", []ckafka.TopicPartition{tp("orders", 0)}, func() {})()
	d.ResumePartitions("w1", []ckafka.TopicPartition{tp("orders", 0)}, func() {})()
	d.RevokePartitions("w1", []ckafka.TopicPartition{tp("orders", 0)}, func() {})()

	var assignedInc, assignedDec, pausedInc, pausedDec bool
	for _, e := range meter.events {
		if e.kind != "gauge" {
			continue
		}
		switch e.name {
		case partitionsAssignedGauge:
			assignedInc = assignedInc || e.inc
			assignedDec = assignedDec || e.dec
		case partitionsPausedGauge:
			pausedInc = pausedInc || e.inc
			pausedDec = pausedDec || e.dec
		}
	}
	if !assignedInc || !assignedDec {
		t.Fatalf("assigned gauge: inc=%v dec=%v, want both", assignedInc, assignedDec)
	}
	if !pausedInc || !pausedDec {
		t.Fatalf("paused gauge: inc=%v dec=%v, want both", pausedInc, pausedDec)
	}
}
