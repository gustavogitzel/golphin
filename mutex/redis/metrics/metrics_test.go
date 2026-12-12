package metrics

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin/metrics"
	"github.com/gustavogitzel/golphin/mutex/redis"
)

// --- recording meter ---

type meterEvent struct {
	kind   string
	name   string
	labels metrics.MetricLabels
	value  float64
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
	return &recordingTimer{m: m, name: name, labels: labels}
}

type recordingCounter struct {
	m      *recordingMeter
	name   string
	labels metrics.MetricLabels
}

func (c *recordingCounter) Inc() {
	c.m.events = append(c.m.events, meterEvent{kind: "counter", name: c.name, labels: c.labels, value: 1})
}
func (c *recordingCounter) Add(float64) {}

type recordingGauge struct {
	m      *recordingMeter
	name   string
	labels metrics.MetricLabels
}

func (g *recordingGauge) Set(v float64) {
	g.m.events = append(g.m.events, meterEvent{kind: "gauge", name: g.name, labels: g.labels, value: v})
}
func (g *recordingGauge) Inc() {}
func (g *recordingGauge) Dec() {}

type recordingTimer struct {
	m      *recordingMeter
	name   string
	labels metrics.MetricLabels
}

func (t *recordingTimer) Record(time.Duration) {
	t.m.events = append(t.m.events, meterEvent{kind: "timer", name: t.name, labels: t.labels})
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

func labelValue(labels metrics.MetricLabels, name string) string {
	for _, l := range labels.Labels() {
		if l.Name == name {
			return l.Value
		}
	}
	return ""
}

func gaugeValue(m *recordingMeter, name string) float64 {
	for _, e := range m.events {
		if e.kind == "gauge" && e.name == name {
			return e.value
		}
	}
	return 0
}

func TestCountingMiddlewareSuccess(t *testing.T) {
	meter := &recordingMeter{}
	mw := CountingMiddleware(meter)

	wrapped := mw(func(ctx context.Context, address string, command redis.RedisCommand) (any, error) {
		return int64(1), nil
	})
	if _, err := wrapped(context.Background(), "localhost:6379", redis.CommandEval); err != nil {
		t.Fatalf("decorate: %v", err)
	}

	names := meter.names("counter")
	if !contains(names, commandTotalCounter) || !contains(names, commandSuccessfulCounter) {
		t.Fatalf("counters = %v, want total and successful", names)
	}
	if contains(names, commandFailedCounter) {
		t.Fatalf("counters = %v, must not contain failed", names)
	}
}

func TestCountingMiddlewareFailed(t *testing.T) {
	meter := &recordingMeter{}
	mw := CountingMiddleware(meter)

	wrapped := mw(func(ctx context.Context, address string, command redis.RedisCommand) (any, error) {
		return nil, errors.New("boom")
	})
	if _, err := wrapped(context.Background(), "localhost:6379", redis.CommandEval); err == nil {
		t.Fatal("expected error")
	}

	names := meter.names("counter")
	if !contains(names, commandTotalCounter) || !contains(names, commandFailedCounter) {
		t.Fatalf("counters = %v, want total and failed", names)
	}

	for _, e := range meter.events {
		if e.name == commandFailedCounter && labelValue(e.labels, errorTypeLabel) == "" {
			t.Fatal("failed counter must carry errorType label")
		}
	}
}

func TestTimingMiddlewareRecordsTimer(t *testing.T) {
	meter := &recordingMeter{}
	mw := TimingMiddleware(meter)

	wrapped := mw(func(ctx context.Context, address string, command redis.RedisCommand) (any, error) {
		return int64(1), nil
	})
	if _, err := wrapped(context.Background(), "localhost:6379", redis.CommandEval); err != nil {
		t.Fatalf("decorate: %v", err)
	}

	if !contains(meter.names("timer"), commandTotalTimer) {
		t.Fatalf("timers = %v, want %s", meter.names("timer"), commandTotalTimer)
	}
}

func TestRedisLabels(t *testing.T) {
	labels := redisLabels("localhost:6379", redis.CommandEval)
	if got := labelValue(labels, redisAddressLabel); got != "localhost:6379" {
		t.Fatalf("redisAddress = %q", got)
	}
	if got := labelValue(labels, redisCommandLabel); got != "EVAL" {
		t.Fatalf("redisCommand = %q", got)
	}
}

func TestConnectionGauge(t *testing.T) {
	meter := &recordingMeter{}
	g := NewConnectionGauge(meter)

	g.SetAvailable(3)
	g.SetUnavailable(2)

	if got := gaugeValue(meter, availableConnectionsGauge); got != 3 {
		t.Fatalf("available gauge = %v, want 3", got)
	}
	if got := gaugeValue(meter, unavailableConnectionsGauge); got != 2 {
		t.Fatalf("unavailable gauge = %v, want 2", got)
	}
}
