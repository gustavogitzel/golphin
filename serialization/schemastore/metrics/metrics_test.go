package metrics

import (
	"context"
	"errors"
	"testing"

	"github.com/gustavogitzel/golphin/metrics"
	"github.com/gustavogitzel/golphin/serialization"
)

type recordingMeter struct {
	counters []string
	timers   []string
	labels   []metrics.MetricLabels
}

func (m *recordingMeter) Counter(name, _ string, labels metrics.MetricLabels) metrics.Counter {
	m.counters = append(m.counters, name)
	m.labels = append(m.labels, labels)
	return metrics.NoopCounter{}
}

func (m *recordingMeter) Gauge(string, string, metrics.MetricLabels) metrics.Gauge {
	return metrics.NoopGauge{}
}

func (m *recordingMeter) Timer(name, _ string, labels metrics.MetricLabels) metrics.Timer {
	m.timers = append(m.timers, name)
	m.labels = append(m.labels, labels)
	return metrics.NoopTimer{}
}

func schemaKey() serialization.SchemaKey {
	return serialization.SchemaKey{
		Encoding:      serialization.JSON,
		Provider:      serialization.JACKSON,
		SchemaType:    "event",
		SchemaVersion: "1",
	}
}

func TestSchemaStoreLabels(t *testing.T) {
	labels := schemaStoreLabels(schemaKey())

	got := map[string]string{}
	for _, l := range labels.Labels() {
		got[l.Name] = l.Value
	}
	if got[schemaIDLabel] != "json:jackson:event" {
		t.Fatalf("%s = %q, want %q", schemaIDLabel, got[schemaIDLabel], "json:jackson:event")
	}
	if got[schemaVersionLabel] != "1" {
		t.Fatalf("%s = %q, want %q", schemaVersionLabel, got[schemaVersionLabel], "1")
	}
}

func TestCountingRegisterMiddlewareSuccess(t *testing.T) {
	meter := &recordingMeter{}
	wrapped := CountingRegisterMiddleware(meter)(func(_ context.Context, _ serialization.SchemaKey, _ serialization.SchemaDefinition, _ serialization.SchemaCompatibilityMode) error {
		return nil
	})

	if err := wrapped(context.Background(), schemaKey(), "def", serialization.BackwardTransitive); err != nil {
		t.Fatalf("register: %v", err)
	}

	if len(meter.counters) != 2 ||
		meter.counters[0] != registerTotalCounter ||
		meter.counters[1] != registerSuccessfulCounter {
		t.Fatalf("counters = %v", meter.counters)
	}
}

func TestCountingRegisterMiddlewareError(t *testing.T) {
	meter := &recordingMeter{}
	wrapped := CountingRegisterMiddleware(meter)(func(_ context.Context, _ serialization.SchemaKey, _ serialization.SchemaDefinition, _ serialization.SchemaCompatibilityMode) error {
		return errors.New("boom")
	})

	if err := wrapped(context.Background(), schemaKey(), "def", serialization.BackwardTransitive); err == nil {
		t.Fatal("expected error")
	}

	if len(meter.counters) != 2 ||
		meter.counters[0] != registerTotalCounter ||
		meter.counters[1] != registerFailedCounter {
		t.Fatalf("counters = %v", meter.counters)
	}

	// The failed counter carries the errorType label.
	labels := meter.labels[1]
	found := false
	for _, l := range labels.Labels() {
		if l.Name == errorTypeLabel {
			found = true
		}
	}
	if !found {
		t.Fatalf("failed counter labels = %v, want errorType label", labels.Labels())
	}
}

func TestCountingGetMiddlewareSuccess(t *testing.T) {
	meter := &recordingMeter{}
	wrapped := CountingGetMiddleware(meter)(func(_ context.Context, _ serialization.SchemaKey) (serialization.SchemaDefinition, error) {
		return "def", nil
	})

	if _, err := wrapped(context.Background(), schemaKey()); err != nil {
		t.Fatalf("get: %v", err)
	}

	if len(meter.counters) != 2 ||
		meter.counters[0] != getTotalCounter ||
		meter.counters[1] != getSuccessfulCounter {
		t.Fatalf("counters = %v", meter.counters)
	}
}

func TestCountingGetMiddlewareError(t *testing.T) {
	meter := &recordingMeter{}
	wrapped := CountingGetMiddleware(meter)(func(_ context.Context, _ serialization.SchemaKey) (serialization.SchemaDefinition, error) {
		return "", errors.New("boom")
	})

	if _, err := wrapped(context.Background(), schemaKey()); err == nil {
		t.Fatal("expected error")
	}

	if len(meter.counters) != 2 ||
		meter.counters[0] != getTotalCounter ||
		meter.counters[1] != getFailedCounter {
		t.Fatalf("counters = %v", meter.counters)
	}
}

func TestTimingRegisterMiddleware(t *testing.T) {
	meter := &recordingMeter{}
	wrapped := TimingRegisterMiddleware(meter)(func(_ context.Context, _ serialization.SchemaKey, _ serialization.SchemaDefinition, _ serialization.SchemaCompatibilityMode) error {
		return nil
	})

	if err := wrapped(context.Background(), schemaKey(), "def", serialization.BackwardTransitive); err != nil {
		t.Fatalf("register: %v", err)
	}

	if len(meter.timers) != 1 || meter.timers[0] != registerTotalTimer {
		t.Fatalf("timers = %v", meter.timers)
	}
}

func TestTimingGetMiddleware(t *testing.T) {
	meter := &recordingMeter{}
	wrapped := TimingGetMiddleware(meter)(func(_ context.Context, _ serialization.SchemaKey) (serialization.SchemaDefinition, error) {
		return "def", nil
	})

	if _, err := wrapped(context.Background(), schemaKey()); err != nil {
		t.Fatalf("get: %v", err)
	}

	if len(meter.timers) != 1 || meter.timers[0] != getTotalTimer {
		t.Fatalf("timers = %v", meter.timers)
	}
}
