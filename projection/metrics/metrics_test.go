package metrics

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin/metrics"
	"github.com/gustavogitzel/golphin/projection"
)

type meterEvent struct {
	kind  string // "counter", "timer" or "gauge"
	name  string
	value float64
}

type recordingMeter struct {
	events []meterEvent
}

func (m *recordingMeter) Counter(name, _ string, _ metrics.MetricLabels) metrics.Counter {
	return &recordingCounter{m: m, name: name}
}
func (m *recordingMeter) Gauge(name, _ string, _ metrics.MetricLabels) metrics.Gauge {
	return &recordingGauge{m: m, name: name}
}
func (m *recordingMeter) Timer(name, _ string, _ metrics.MetricLabels) metrics.Timer {
	return &recordingTimer{m: m, name: name}
}

type recordingCounter struct {
	m    *recordingMeter
	name string
}

func (c *recordingCounter) Inc() {
	c.m.events = append(c.m.events, meterEvent{kind: "counter", name: c.name, value: 1})
}
func (c *recordingCounter) Add(v float64) {
	c.m.events = append(c.m.events, meterEvent{kind: "counter", name: c.name, value: v})
}

type recordingGauge struct {
	m    *recordingMeter
	name string
}

func (g *recordingGauge) Set(v float64) {
	g.m.events = append(g.m.events, meterEvent{kind: "gauge", name: g.name, value: v})
}
func (g *recordingGauge) Inc() {
	g.m.events = append(g.m.events, meterEvent{kind: "gauge", name: g.name, value: 1})
}
func (g *recordingGauge) Dec() {
	g.m.events = append(g.m.events, meterEvent{kind: "gauge", name: g.name, value: -1})
}

type recordingTimer struct {
	m    *recordingMeter
	name string
}

func (t *recordingTimer) Record(time.Duration) {
	t.m.events = append(t.m.events, meterEvent{kind: "timer", name: t.name})
}

func (m *recordingMeter) count(name string) float64 {
	var total float64
	for _, e := range m.events {
		if e.name == name {
			total += e.value
		}
	}
	return total
}

func (m *recordingMeter) has(kind, name string) bool {
	for _, e := range m.events {
		if e.kind == kind && e.name == name {
			return true
		}
	}
	return false
}

func (m *recordingMeter) gauges(name string) []float64 {
	var out []float64
	for _, e := range m.events {
		if e.kind == "gauge" && e.name == name {
			out = append(out, e.value)
		}
	}
	return out
}

func TestCountingProjectionMiddlewareSuccess(t *testing.T) {
	m := &recordingMeter{}
	mw := CountingProjectionMiddleware(m)("order-summary")

	next := projection.ExecuteFunc(func(context.Context) (int, error) { return 5, nil })
	if _, err := mw(next)(context.Background()); err != nil {
		t.Fatal(err)
	}

	if got := m.count(eventsTotalCounter); got != 5 {
		t.Fatalf("events total = %v, want 5", got)
	}
	if got := m.count(failedCounter); got != 0 {
		t.Fatalf("failed = %v, want 0", got)
	}
}

func TestCountingProjectionMiddlewareError(t *testing.T) {
	m := &recordingMeter{}
	mw := CountingProjectionMiddleware(m)("order-summary")

	wantErr := errors.New("boom")
	next := projection.ExecuteFunc(func(context.Context) (int, error) { return 1, wantErr })
	if _, err := mw(next)(context.Background()); !errors.Is(err, wantErr) {
		t.Fatalf("err = %v, want %v", err, wantErr)
	}

	if got := m.count(failedCounter); got != 1 {
		t.Fatalf("failed = %v, want 1", got)
	}
	if got := m.count(eventsTotalCounter); got != 0 {
		t.Fatalf("events total = %v, want 0", got)
	}
}

func TestTimingProjectionMiddleware(t *testing.T) {
	m := &recordingMeter{}
	mw := TimingProjectionMiddleware(m)("order-summary")

	next := projection.ExecuteFunc(func(context.Context) (int, error) { return 1, nil })
	if _, err := mw(next)(context.Background()); err != nil {
		t.Fatal(err)
	}

	if !m.has("timer", batchTotalTimer) {
		t.Fatalf("timer %s not recorded", batchTotalTimer)
	}
}
