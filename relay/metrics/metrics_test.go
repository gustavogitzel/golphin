package metrics

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin/metrics"
	"github.com/gustavogitzel/golphin/relay"
)

type meterEvent struct {
	kind  string // "counter" or "timer"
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

func TestCountingWorkerMiddlewareSuccess(t *testing.T) {
	m := &recordingMeter{}
	mw := CountingWorkerMiddleware(m)

	next := relay.WorkerExecuteFunc(func(context.Context) (int, error) { return 5, nil })
	if _, err := mw(next)(context.Background()); err != nil {
		t.Fatal(err)
	}

	if got := m.count(batchTotalCounter); got != 1 {
		t.Fatalf("batch total = %v, want 1", got)
	}
	if got := m.count(batchSuccessfulCounter); got != 1 {
		t.Fatalf("batch successful = %v, want 1", got)
	}
	if got := m.count(entriesTotalCounter); got != 5 {
		t.Fatalf("entries total = %v, want 5", got)
	}
	if got := m.count(batchFailedCounter); got != 0 {
		t.Fatalf("batch failed = %v, want 0", got)
	}
}

func TestCountingWorkerMiddlewareError(t *testing.T) {
	m := &recordingMeter{}
	mw := CountingWorkerMiddleware(m)

	wantErr := errors.New("boom")
	next := relay.WorkerExecuteFunc(func(context.Context) (int, error) { return 0, wantErr })
	if _, err := mw(next)(context.Background()); !errors.Is(err, wantErr) {
		t.Fatalf("err = %v, want %v", err, wantErr)
	}

	if got := m.count(batchTotalCounter); got != 1 {
		t.Fatalf("batch total = %v, want 1", got)
	}
	if got := m.count(batchFailedCounter); got != 1 {
		t.Fatalf("batch failed = %v, want 1", got)
	}
	if got := m.count(batchSuccessfulCounter); got != 0 {
		t.Fatalf("batch successful = %v, want 0", got)
	}
	if got := m.count(entriesTotalCounter); got != 0 {
		t.Fatalf("entries total = %v, want 0", got)
	}
}

func TestTimingWorkerMiddleware(t *testing.T) {
	m := &recordingMeter{}
	mw := TimingWorkerMiddleware(m)

	next := relay.WorkerExecuteFunc(func(context.Context) (int, error) { return 1, nil })
	if _, err := mw(next)(context.Background()); err != nil {
		t.Fatal(err)
	}

	if !m.has("timer", batchTotalTimer) {
		t.Fatalf("timer %s not recorded", batchTotalTimer)
	}
}
