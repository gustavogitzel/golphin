package metrics

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventstore"
	"github.com/gustavogitzel/golphin/metrics"
)

// --- test identity ---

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

func eventValue(m *recordingMeter, name string) float64 {
	for _, e := range m.events {
		if e.kind == "counter" && e.name == name {
			return e.value
		}
	}
	return 0
}

// --- append ---

func TestCountingMiddlewareAppendSuccess(t *testing.T) {
	meter := &recordingMeter{}
	d := CountingMiddleware(meter, stubAggregateRegistry{})

	wrapped := d.AppendToStream(func(_ context.Context, _ eventstore.EventStoreID, _ golphin.AggregateID, _ eventstore.RawEventStreamVersion) error {
		return nil
	})
	if err := wrapped(context.Background(), "store-1", testID("agg-1"), eventstore.RawEventStreamVersion{}); err != nil {
		t.Fatalf("append: %v", err)
	}

	names := meter.names("counter")
	if !contains(names, appendTotalCounter) || !contains(names, appendSuccessfulCounter) {
		t.Fatalf("counters = %v, want total and successful", names)
	}
	if contains(names, appendFailedCounter) {
		t.Fatalf("counters = %v, must not contain failed", names)
	}
}

func TestCountingMiddlewareAppendFailed(t *testing.T) {
	meter := &recordingMeter{}
	d := CountingMiddleware(meter, stubAggregateRegistry{})

	wrapped := d.AppendToStream(func(_ context.Context, _ eventstore.EventStoreID, _ golphin.AggregateID, _ eventstore.RawEventStreamVersion) error {
		return errors.New("boom")
	})
	if err := wrapped(context.Background(), "store-1", testID("agg-1"), eventstore.RawEventStreamVersion{}); err == nil {
		t.Fatal("expected error")
	}

	names := meter.names("counter")
	if !contains(names, appendTotalCounter) || !contains(names, appendFailedCounter) {
		t.Fatalf("counters = %v, want total and failed", names)
	}
	if contains(names, appendSuccessfulCounter) {
		t.Fatalf("counters = %v, must not contain successful", names)
	}

	for _, e := range meter.events {
		if e.name == appendFailedCounter && labelValue(e.labels, errorTypeLabel) == "" {
			t.Fatal("failed counter must carry errorType label")
		}
	}
}

// --- load ---

func TestCountingMiddlewareLoadSuccess(t *testing.T) {
	meter := &recordingMeter{}
	d := CountingMiddleware(meter, stubAggregateRegistry{})

	raws := []eventstore.RawEventStreamVersion{{}, {}}
	wrapped := d.LoadEventStream(func(_ context.Context, _ eventstore.EventStoreID, _ golphin.AggregateID) ([]eventstore.RawEventStreamVersion, error) {
		return raws, nil
	})
	if _, err := wrapped(context.Background(), "store-1", testID("agg-1")); err != nil {
		t.Fatalf("load: %v", err)
	}

	names := meter.names("counter")
	if !contains(names, loadTotalCounter) ||
		!contains(names, loadSuccessfulCounter) ||
		!contains(names, versionLoadSuccessfulCounter) {
		t.Fatalf("counters = %v, want total/successful/version-successful", names)
	}
	if contains(names, loadFailedCounter) {
		t.Fatalf("counters = %v, must not contain failed", names)
	}
	if got := eventValue(meter, versionLoadSuccessfulCounter); got != 2 {
		t.Fatalf("version load successful value = %v, want 2", got)
	}
}

func TestCountingMiddlewareLoadFailed(t *testing.T) {
	meter := &recordingMeter{}
	d := CountingMiddleware(meter, stubAggregateRegistry{})

	wrapped := d.LoadEventStream(func(_ context.Context, _ eventstore.EventStoreID, _ golphin.AggregateID) ([]eventstore.RawEventStreamVersion, error) {
		return nil, errors.New("boom")
	})
	if _, err := wrapped(context.Background(), "store-1", testID("agg-1")); err == nil {
		t.Fatal("expected error")
	}

	names := meter.names("counter")
	if !contains(names, loadTotalCounter) || !contains(names, loadFailedCounter) {
		t.Fatalf("counters = %v, want total and failed", names)
	}
	if contains(names, loadSuccessfulCounter) {
		t.Fatalf("counters = %v, must not contain successful", names)
	}
}

// --- find latest ---

func TestCountingMiddlewareFindLatestSuccess(t *testing.T) {
	meter := &recordingMeter{}
	d := CountingMiddleware(meter, stubAggregateRegistry{})

	wrapped := d.FindLatestVersion(func(_ context.Context, _ eventstore.EventStoreID, _ golphin.AggregateID) (golphin.Version, error) {
		return 3, nil
	})
	if _, err := wrapped(context.Background(), "store-1", testID("agg-1")); err != nil {
		t.Fatalf("find latest: %v", err)
	}

	names := meter.names("counter")
	if !contains(names, versionFindTotalCounter) || !contains(names, versionFindSuccessfulCounter) {
		t.Fatalf("counters = %v, want total and successful", names)
	}
}

func TestCountingMiddlewareFindLatestFailed(t *testing.T) {
	meter := &recordingMeter{}
	d := CountingMiddleware(meter, stubAggregateRegistry{})

	wrapped := d.FindLatestVersion(func(_ context.Context, _ eventstore.EventStoreID, _ golphin.AggregateID) (golphin.Version, error) {
		return 0, errors.New("boom")
	})
	if _, err := wrapped(context.Background(), "store-1", testID("agg-1")); err == nil {
		t.Fatal("expected error")
	}

	names := meter.names("counter")
	if !contains(names, versionFindTotalCounter) || !contains(names, versionFindFailedCounter) {
		t.Fatalf("counters = %v, want total and failed", names)
	}
}

// --- timers ---

func TestTimingMiddlewareRecordsTimers(t *testing.T) {
	meter := &recordingMeter{}
	d := TimingMiddleware(meter, stubAggregateRegistry{})

	appendFn := d.AppendToStream(func(_ context.Context, _ eventstore.EventStoreID, _ golphin.AggregateID, _ eventstore.RawEventStreamVersion) error {
		return nil
	})
	if err := appendFn(context.Background(), "store-1", testID("agg-1"), eventstore.RawEventStreamVersion{}); err != nil {
		t.Fatalf("append: %v", err)
	}

	loadFn := d.LoadEventStream(func(_ context.Context, _ eventstore.EventStoreID, _ golphin.AggregateID) ([]eventstore.RawEventStreamVersion, error) {
		return nil, nil
	})
	if _, err := loadFn(context.Background(), "store-1", testID("agg-1")); err != nil {
		t.Fatalf("load: %v", err)
	}

	findFn := d.FindLatestVersion(func(_ context.Context, _ eventstore.EventStoreID, _ golphin.AggregateID) (golphin.Version, error) {
		return 0, nil
	})
	if _, err := findFn(context.Background(), "store-1", testID("agg-1")); err != nil {
		t.Fatalf("find latest: %v", err)
	}

	names := meter.names("timer")
	for _, want := range []string{appendTotalTimer, loadTotalTimer, versionFindTimer} {
		if !contains(names, want) {
			t.Fatalf("timers = %v, want %s", names, want)
		}
	}
}

// --- labels ---

func TestEventStreamLabels(t *testing.T) {
	labels := eventStreamLabels("store-1", testID("agg-1"), stubAggregateRegistry{})
	if got := labelValue(labels, eventStoreLabel); got != "store-1" {
		t.Fatalf("eventStore = %q, want store-1", got)
	}
	if got := labelValue(labels, aggregateTypeLabel); got != "test" {
		t.Fatalf("aggregateType = %q, want test", got)
	}
}
