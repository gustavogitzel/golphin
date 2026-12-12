package metrics

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/metrics"
	"github.com/gustavogitzel/golphin/snapshotbus"
)

type testAggregateID string

func (id testAggregateID) String() string        { return string(id) }
func (id testAggregateID) AggregateType() string { return "order" }

type testRoot struct{ id string }

func (r testRoot) ID() testAggregateID { return testAggregateID(r.id) }

// --- recording meter ---

type meterEvent struct {
	kind   string
	name   string
	labels metrics.MetricLabels
}

type recordingMeter struct {
	events []meterEvent
}

func (m *recordingMeter) Counter(name, _ string, labels metrics.MetricLabels) metrics.Counter {
	return &recordingCounter{m: m, name: name, labels: labels}
}
func (m *recordingMeter) Gauge(name, _ string, labels metrics.MetricLabels) metrics.Gauge {
	return recordingGauge{}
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
	c.m.events = append(c.m.events, meterEvent{kind: "counter", name: c.name, labels: c.labels})
}
func (c *recordingCounter) Add(float64) {}

type recordingGauge struct{}

func (recordingGauge) Set(float64) {}
func (recordingGauge) Inc()        {}
func (recordingGauge) Dec()        {}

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

func dispatchedSnapshot() snapshotbus.DispatchedSnapshot[testAggregateID, testRoot] {
	return snapshotbus.DispatchedSnapshot[testAggregateID, testRoot]{
		Snapshot:     golphin.AggregateSnapshot[testAggregateID, testRoot]{Root: testRoot{id: "o1"}, Version: 5, TakenOn: time.Now()},
		DispatchedOn: time.Now(),
		AggregateKey: golphin.AggregateKey{AggregateType: "order", AggregateID: "o1"},
	}
}

func TestCountingSnapshotDispatcherSuccess(t *testing.T) {
	meter := &recordingMeter{}
	mw := CountingSnapshotDispatcherMiddleware[testAggregateID, testRoot](meter)

	wrapped := mw(func(_ context.Context, _ snapshotbus.DispatchedSnapshot[testAggregateID, testRoot]) error {
		return nil
	})
	if err := wrapped(context.Background(), dispatchedSnapshot()); err != nil {
		t.Fatalf("dispatch: %v", err)
	}

	names := meter.names("counter")
	if !contains(names, dispatcherTotalCounter) || !contains(names, dispatcherSuccessCounter) {
		t.Fatalf("counters = %v, want total and successful", names)
	}
	if contains(names, dispatcherFailedCounter) {
		t.Fatalf("counters = %v, must not contain failed", names)
	}
}

func TestCountingSnapshotDispatcherFailed(t *testing.T) {
	meter := &recordingMeter{}
	mw := CountingSnapshotDispatcherMiddleware[testAggregateID, testRoot](meter)

	wrapped := mw(func(_ context.Context, _ snapshotbus.DispatchedSnapshot[testAggregateID, testRoot]) error {
		return errors.New("boom")
	})
	if err := wrapped(context.Background(), dispatchedSnapshot()); err == nil {
		t.Fatal("expected error")
	}

	names := meter.names("counter")
	if !contains(names, dispatcherTotalCounter) || !contains(names, dispatcherFailedCounter) {
		t.Fatalf("counters = %v, want total and failed", names)
	}

	for _, e := range meter.events {
		if e.name == dispatcherFailedCounter && labelValue(e.labels, errorTypeLabel) == "" {
			t.Fatal("failed counter must carry errorType label")
		}
	}
}

func TestCountingSnapshotHandlerSuccess(t *testing.T) {
	meter := &recordingMeter{}
	mw := CountingSnapshotHandlerMiddleware[testAggregateID, testRoot](meter)

	wrapped := mw(func(_ context.Context, _ snapshotbus.HandledSnapshot[testAggregateID, testRoot]) error {
		return nil
	})
	if err := wrapped(context.Background(), dispatchedSnapshot().Handled()); err != nil {
		t.Fatalf("handle: %v", err)
	}

	names := meter.names("counter")
	if !contains(names, handlerTotalCounter) || !contains(names, handlerSuccessCounter) {
		t.Fatalf("counters = %v, want total and successful", names)
	}
}

func TestCountingSnapshotHandlerFailed(t *testing.T) {
	meter := &recordingMeter{}
	mw := CountingSnapshotHandlerMiddleware[testAggregateID, testRoot](meter)

	wrapped := mw(func(_ context.Context, _ snapshotbus.HandledSnapshot[testAggregateID, testRoot]) error {
		return errors.New("boom")
	})
	if err := wrapped(context.Background(), dispatchedSnapshot().Handled()); err == nil {
		t.Fatal("expected error")
	}

	names := meter.names("counter")
	if !contains(names, handlerTotalCounter) || !contains(names, handlerFailedCounter) {
		t.Fatalf("counters = %v, want total and failed", names)
	}
}

func TestTimingMiddlewaresRecordTimers(t *testing.T) {
	meter := &recordingMeter{}
	dmw := TimingSnapshotDispatcherMiddleware[testAggregateID, testRoot](meter)
	hmw := TimingSnapshotHandlerMiddleware[testAggregateID, testRoot](meter)

	dw := dmw(func(_ context.Context, _ snapshotbus.DispatchedSnapshot[testAggregateID, testRoot]) error { return nil })
	if err := dw(context.Background(), dispatchedSnapshot()); err != nil {
		t.Fatalf("dispatch: %v", err)
	}

	hw := hmw(func(_ context.Context, _ snapshotbus.HandledSnapshot[testAggregateID, testRoot]) error { return nil })
	if err := hw(context.Background(), dispatchedSnapshot().Handled()); err != nil {
		t.Fatalf("handle: %v", err)
	}

	names := meter.names("timer")
	for _, want := range []string{dispatcherDelayTimer, dispatcherTotalTimer, handlerDelayTimer, handlerTotalTimer} {
		if !contains(names, want) {
			t.Fatalf("timers = %v, want %s", names, want)
		}
	}
}

func TestBaseLabels(t *testing.T) {
	labels := baseLabels(dispatchedSnapshot())
	if got := labelValue(labels, aggregateTypeLabel); got != "order" {
		t.Fatalf("aggregateType = %q, want order", got)
	}
	if got := labelValue(labels, snapshotLabel); got == "" {
		t.Fatal("snapshot label must not be empty")
	}
}

type labeledRoot struct{ id string }

func (r labeledRoot) ID() testAggregateID { return testAggregateID(r.id) }

func (labeledRoot) MetricLabels() metrics.MetricLabels {
	return metrics.NewMetricLabels(metrics.MetricLabel{Name: "custom", Value: "v"})
}

func TestBaseLabelsExcludesCustom(t *testing.T) {
	dispatched := snapshotbus.DispatchedSnapshot[testAggregateID, labeledRoot]{
		Snapshot:     golphin.AggregateSnapshot[testAggregateID, labeledRoot]{Root: labeledRoot{id: "o1"}},
		AggregateKey: golphin.AggregateKey{AggregateType: "order", AggregateID: "o1"},
	}
	labels := baseLabels(dispatched)
	if got := labelValue(labels, "custom"); got != "" {
		t.Fatalf("custom label = %q, want empty (custom labels dropped)", got)
	}
}
