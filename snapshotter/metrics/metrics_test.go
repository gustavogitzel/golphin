package metrics

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/metrics"
	"github.com/gustavogitzel/golphin/snapshotter"
)

type testID string

func (id testID) String() string { return string(id) }

type stubAggregateRegistry struct{}

func (stubAggregateRegistry) FindByAggregateID(id golphin.AggregateID) (golphin.AggregateMetadata, error) {
	return golphin.AggregateMetadata{Name: "test"}, nil
}

// --- recording meter ---

type meterEvent struct {
	kind   string // "counter" or "timer"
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
func (c *recordingCounter) Add(v float64) {
	c.m.events = append(c.m.events, meterEvent{kind: "counter", name: c.name, labels: c.labels, value: v})
}

type recordingGauge struct {
	m      *recordingMeter
	name   string
	labels metrics.MetricLabels
}

func (g *recordingGauge) Set(v float64) {}
func (g *recordingGauge) Inc()          {}
func (g *recordingGauge) Dec()          {}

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

// --- counting: check ---

func TestCountingMiddlewareCheckSuccess(t *testing.T) {
	meter := &recordingMeter{}
	d := CountingMiddleware(meter, stubAggregateRegistry{})

	wrapped := d.CheckSnapshot(func(_ context.Context, _ golphin.AggregateID) (golphin.VersionRange, error) {
		return golphin.NewVersionRange(1, 3), nil
	})
	if _, err := wrapped(context.Background(), testID("agg-1")); err != nil {
		t.Fatalf("check: %v", err)
	}

	names := meter.names("counter")
	if !contains(names, checkedTotalCounter) || !contains(names, checkedSuccessfulCounter) {
		t.Fatalf("counters = %v, want total and successful", names)
	}
	if contains(names, checkedFailedCounter) {
		t.Fatalf("counters = %v, must not contain failed", names)
	}
}

func TestCountingMiddlewareCheckFailed(t *testing.T) {
	meter := &recordingMeter{}
	d := CountingMiddleware(meter, stubAggregateRegistry{})

	wrapped := d.CheckSnapshot(func(_ context.Context, _ golphin.AggregateID) (golphin.VersionRange, error) {
		return golphin.VersionRange{}, errors.New("boom")
	})
	if _, err := wrapped(context.Background(), testID("agg-1")); err == nil {
		t.Fatal("expected error")
	}

	names := meter.names("counter")
	if !contains(names, checkedTotalCounter) || !contains(names, checkedFailedCounter) {
		t.Fatalf("counters = %v, want total and failed", names)
	}
	if contains(names, checkedSuccessfulCounter) {
		t.Fatalf("counters = %v, must not contain successful", names)
	}

	for _, e := range meter.events {
		if e.name == checkedFailedCounter && labelValue(e.labels, errorTypeLabel) == "" {
			t.Fatal("failed counter must carry errorType label")
		}
	}
}

// --- counting: take ---

func TestCountingMiddlewareTakeSuccess(t *testing.T) {
	meter := &recordingMeter{}
	d := CountingMiddleware(meter, stubAggregateRegistry{})

	wrapped := d.TakeSnapshot(func(_ context.Context, _ golphin.AggregateID) error {
		return nil
	})
	if err := wrapped(context.Background(), testID("agg-1")); err != nil {
		t.Fatalf("take: %v", err)
	}

	names := meter.names("counter")
	if !contains(names, takenTotalCounter) || !contains(names, takenSuccessfulCounter) {
		t.Fatalf("counters = %v, want total and successful", names)
	}
	if contains(names, takenFailedCounter) {
		t.Fatalf("counters = %v, must not contain failed", names)
	}
}

func TestCountingMiddlewareTakeFailed(t *testing.T) {
	meter := &recordingMeter{}
	d := CountingMiddleware(meter, stubAggregateRegistry{})

	wrapped := d.TakeSnapshot(func(_ context.Context, _ golphin.AggregateID) error {
		return errors.New("boom")
	})
	if err := wrapped(context.Background(), testID("agg-1")); err == nil {
		t.Fatal("expected error")
	}

	names := meter.names("counter")
	if !contains(names, takenTotalCounter) || !contains(names, takenFailedCounter) {
		t.Fatalf("counters = %v, want total and failed", names)
	}
	if contains(names, takenSuccessfulCounter) {
		t.Fatalf("counters = %v, must not contain successful", names)
	}
}

// --- timers ---

func TestTimingMiddlewareRecordsTimers(t *testing.T) {
	meter := &recordingMeter{}
	d := TimingMiddleware(meter, stubAggregateRegistry{})

	checkFn := d.CheckSnapshot(func(_ context.Context, _ golphin.AggregateID) (golphin.VersionRange, error) {
		return golphin.NewVersionRange(1, 3), nil
	})
	if _, err := checkFn(context.Background(), testID("agg-1")); err != nil {
		t.Fatalf("check: %v", err)
	}

	takeFn := d.TakeSnapshot(func(_ context.Context, _ golphin.AggregateID) error {
		return nil
	})
	if err := takeFn(context.Background(), testID("agg-1")); err != nil {
		t.Fatalf("take: %v", err)
	}

	names := meter.names("timer")
	for _, want := range []string{checkedTotalTimer, takenTotalTimer} {
		if !contains(names, want) {
			t.Fatalf("timers = %v, want %s", names, want)
		}
	}
}

// --- labels ---

func TestSnapshotterLabels(t *testing.T) {
	labels := snapshotterLabels(testID("agg-1"), stubAggregateRegistry{})
	if got := labelValue(labels, aggregateTypeLabel); got != "test" {
		t.Fatalf("aggregateType = %q, want test", got)
	}
}

func TestSnapshotterErrorLabels(t *testing.T) {
	labels := snapshotterErrorLabels(testID("agg-1"), stubAggregateRegistry{}, snapshotter.ThresholdNotFoundError{AggregateName: "test"})
	if got := labelValue(labels, aggregateTypeLabel); got != "test" {
		t.Fatalf("aggregateType = %q, want test", got)
	}
	if got := labelValue(labels, errorTypeLabel); got != "snapshotter.ThresholdNotFoundError" {
		t.Fatalf("errorType = %q, want snapshotter.ThresholdNotFoundError", got)
	}
}
