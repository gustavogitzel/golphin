package metrics

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/metrics"
	"github.com/gustavogitzel/golphin/snapshotstore"
)

type testID string

func (id testID) String() string { return string(id) }

type stubAggregateRegistry struct{}

func (stubAggregateRegistry) FindByAggregateID(id golphin.AggregateID) (golphin.AggregateMetadata, error) {
	return golphin.AggregateMetadata{Name: "test"}, nil
}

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
	return &recordingGauge{}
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
	c.m.events = append(c.m.events, meterEvent{"counter", c.name, c.labels})
}
func (c *recordingCounter) Add(float64) {}

type recordingGauge struct{}

func (g *recordingGauge) Set(float64) {}
func (g *recordingGauge) Inc()        {}
func (g *recordingGauge) Dec()        {}

type recordingTimer struct {
	m      *recordingMeter
	name   string
	labels metrics.MetricLabels
}

func (t *recordingTimer) Record(time.Duration) {
	t.m.events = append(t.m.events, meterEvent{"timer", t.name, t.labels})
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

func TestCountingMiddlewareSaveSuccess(t *testing.T) {
	meter := &recordingMeter{}
	d := CountingMiddleware(meter, stubAggregateRegistry{})

	wrapped := d.SaveSnapshot(func(_ context.Context, _ snapshotstore.SnapshotStoreID, _ golphin.AggregateID, _ snapshotstore.RawAggregateSnapshot) error {
		return nil
	})
	if err := wrapped(context.Background(), "store-1", testID("agg-1"), snapshotstore.RawAggregateSnapshot{}); err != nil {
		t.Fatalf("save: %v", err)
	}

	names := meter.names("counter")
	if !contains(names, saveTotalCounter) || !contains(names, saveSuccessfulCounter) {
		t.Fatalf("counters = %v, want total and successful", names)
	}
	if contains(names, saveFailedCounter) {
		t.Fatalf("counters = %v, must not contain failed", names)
	}
}

func TestCountingMiddlewareSaveFailed(t *testing.T) {
	meter := &recordingMeter{}
	d := CountingMiddleware(meter, stubAggregateRegistry{})

	wrapped := d.SaveSnapshot(func(_ context.Context, _ snapshotstore.SnapshotStoreID, _ golphin.AggregateID, _ snapshotstore.RawAggregateSnapshot) error {
		return errors.New("boom")
	})
	if err := wrapped(context.Background(), "store-1", testID("agg-1"), snapshotstore.RawAggregateSnapshot{}); err == nil {
		t.Fatal("expected error")
	}

	names := meter.names("counter")
	if !contains(names, saveTotalCounter) || !contains(names, saveFailedCounter) {
		t.Fatalf("counters = %v, want total and failed", names)
	}
	if contains(names, saveSuccessfulCounter) {
		t.Fatalf("counters = %v, must not contain successful", names)
	}

	for _, e := range meter.events {
		if e.name == saveFailedCounter && labelValue(e.labels, errorTypeLabel) == "" {
			t.Fatal("failed counter must carry errorType label")
		}
	}
}

func TestCountingMiddlewareFind(t *testing.T) {
	meter := &recordingMeter{}
	d := CountingMiddleware(meter, stubAggregateRegistry{})

	wrapped := d.FindSnapshot(func(_ context.Context, _ snapshotstore.SnapshotStoreID, _ golphin.AggregateID) (*snapshotstore.RawAggregateSnapshot, error) {
		return nil, nil
	})
	if _, err := wrapped(context.Background(), "store-1", testID("agg-1")); err != nil {
		t.Fatalf("find: %v", err)
	}

	names := meter.names("counter")
	if !contains(names, findTotalCounter) || !contains(names, findSuccessfulCounter) {
		t.Fatalf("counters = %v, want total and successful", names)
	}
}

func TestCountingMiddlewareRemoveAndFindLatest(t *testing.T) {
	meter := &recordingMeter{}
	d := CountingMiddleware(meter, stubAggregateRegistry{})

	remove := d.RemoveSnapshot(func(_ context.Context, _ snapshotstore.SnapshotStoreID, _ golphin.AggregateID, _ *golphin.Version) error {
		return nil
	})
	if err := remove(context.Background(), "store-1", testID("agg-1"), nil); err != nil {
		t.Fatalf("remove: %v", err)
	}

	findLatest := d.FindLatestVersion(func(_ context.Context, _ snapshotstore.SnapshotStoreID, _ golphin.AggregateID) (golphin.Version, error) {
		return 1, nil
	})
	if _, err := findLatest(context.Background(), "store-1", testID("agg-1")); err != nil {
		t.Fatalf("find latest: %v", err)
	}

	names := meter.names("counter")
	for _, want := range []string{removeTotalCounter, removeSuccessfulCounter, versionFindTotalCounter, versionFindSuccessfulCounter} {
		if !contains(names, want) {
			t.Fatalf("counters = %v, want %s", names, want)
		}
	}
}

func TestTimingMiddlewareRecordsTimers(t *testing.T) {
	meter := &recordingMeter{}
	d := TimingMiddleware(meter, stubAggregateRegistry{})

	save := d.SaveSnapshot(func(_ context.Context, _ snapshotstore.SnapshotStoreID, _ golphin.AggregateID, _ snapshotstore.RawAggregateSnapshot) error {
		return nil
	})
	_ = save(context.Background(), "store-1", testID("agg-1"), snapshotstore.RawAggregateSnapshot{})

	find := d.FindSnapshot(func(_ context.Context, _ snapshotstore.SnapshotStoreID, _ golphin.AggregateID) (*snapshotstore.RawAggregateSnapshot, error) {
		return nil, nil
	})
	_, _ = find(context.Background(), "store-1", testID("agg-1"))

	remove := d.RemoveSnapshot(func(_ context.Context, _ snapshotstore.SnapshotStoreID, _ golphin.AggregateID, _ *golphin.Version) error {
		return nil
	})
	_ = remove(context.Background(), "store-1", testID("agg-1"), nil)

	findLatest := d.FindLatestVersion(func(_ context.Context, _ snapshotstore.SnapshotStoreID, _ golphin.AggregateID) (golphin.Version, error) {
		return 1, nil
	})
	_, _ = findLatest(context.Background(), "store-1", testID("agg-1"))

	names := meter.names("timer")
	for _, want := range []string{saveTotalTimer, findTotalTimer, removeTotalTimer, versionFindTotalTimer} {
		if !contains(names, want) {
			t.Fatalf("timers = %v, want %s", names, want)
		}
	}
}

func TestStreamLabels(t *testing.T) {
	labels := streamLabels("store-1", testID("agg-1"), stubAggregateRegistry{})
	if got := labelValue(labels, snapshotStoreLabel); got != "store-1" {
		t.Fatalf("snapshotStore = %q, want store-1", got)
	}
	if got := labelValue(labels, aggregateTypeLabel); got != "test" {
		t.Fatalf("aggregateType = %q, want test", got)
	}
}
