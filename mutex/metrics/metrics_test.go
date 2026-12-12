package metrics

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin/metrics"
	"github.com/gustavogitzel/golphin/mutex"
)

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
	c.m.events = append(c.m.events, meterEvent{kind: "counter", name: c.name, labels: c.labels})
}
func (c *recordingCounter) Add(float64) {}

type recordingGauge struct {
	m      *recordingMeter
	name   string
	labels metrics.MetricLabels
}

func (g *recordingGauge) Set(float64) {}
func (g *recordingGauge) Inc()        {}
func (g *recordingGauge) Dec()        {}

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

func key() mutex.ResourceKey {
	return mutex.ResourceKey{ID: mutex.ResourceID("id-1"), Type: mutex.ResourceType("aggregateA"), TransactionID: mutex.TransactionID("tx-1")}
}

func TestCountingMiddlewareLockSuccess(t *testing.T) {
	meter := &recordingMeter{}
	d := CountingMiddleware(meter)

	wrapped := d.OnLock(func(_ context.Context, _ mutex.ResourceKey) (mutex.LockResult, error) {
		return "token", nil
	})
	if _, err := wrapped(context.Background(), key()); err != nil {
		t.Fatalf("lock: %v", err)
	}

	names := meter.names("counter")
	if !contains(names, lockTotalCounter) || !contains(names, lockSuccessfulCounter) {
		t.Fatalf("counters = %v, want total and successful", names)
	}
	if contains(names, lockFailedCounter) {
		t.Fatalf("counters = %v, must not contain failed", names)
	}
}

func TestCountingMiddlewareLockFailed(t *testing.T) {
	meter := &recordingMeter{}
	d := CountingMiddleware(meter)

	wrapped := d.OnLock(func(_ context.Context, _ mutex.ResourceKey) (mutex.LockResult, error) {
		return nil, errors.New("boom")
	})
	if _, err := wrapped(context.Background(), key()); err == nil {
		t.Fatal("expected error")
	}

	names := meter.names("counter")
	if !contains(names, lockTotalCounter) || !contains(names, lockFailedCounter) {
		t.Fatalf("counters = %v, want total and failed", names)
	}

	for _, e := range meter.events {
		if e.name == lockFailedCounter && labelValue(e.labels, errorTypeLabel) == "" {
			t.Fatal("failed counter must carry errorType label")
		}
	}
}

func TestCountingMiddlewareReleaseSuccess(t *testing.T) {
	meter := &recordingMeter{}
	d := CountingMiddleware(meter)

	wrapped := d.OnRelease(func(_ context.Context, _ mutex.ResourceKey, _ mutex.LockResult) error {
		return nil
	})
	if err := wrapped(context.Background(), key(), "token"); err != nil {
		t.Fatalf("release: %v", err)
	}

	names := meter.names("counter")
	if !contains(names, releaseTotalCounter) || !contains(names, releaseSuccessfulCntr) {
		t.Fatalf("counters = %v, want total and successful", names)
	}
}

func TestCountingMiddlewareReleaseFailed(t *testing.T) {
	meter := &recordingMeter{}
	d := CountingMiddleware(meter)

	wrapped := d.OnRelease(func(_ context.Context, _ mutex.ResourceKey, _ mutex.LockResult) error {
		return errors.New("boom")
	})
	if err := wrapped(context.Background(), key(), "token"); err == nil {
		t.Fatal("expected error")
	}

	names := meter.names("counter")
	if !contains(names, releaseTotalCounter) || !contains(names, releaseFailedCounter) {
		t.Fatalf("counters = %v, want total and failed", names)
	}
}

func TestTimingMiddlewareRecordsTimers(t *testing.T) {
	meter := &recordingMeter{}
	d := TimingMiddleware(meter)

	lockFn := d.OnLock(func(_ context.Context, _ mutex.ResourceKey) (mutex.LockResult, error) {
		return "token", nil
	})
	if _, err := lockFn(context.Background(), key()); err != nil {
		t.Fatalf("lock: %v", err)
	}

	releaseFn := d.OnRelease(func(_ context.Context, _ mutex.ResourceKey, _ mutex.LockResult) error {
		return nil
	})
	if err := releaseFn(context.Background(), key(), "token"); err != nil {
		t.Fatalf("release: %v", err)
	}

	names := meter.names("timer")
	for _, want := range []string{lockTotalTimer, releaseTotalTimer} {
		if !contains(names, want) {
			t.Fatalf("timers = %v, want %s", names, want)
		}
	}
}

func TestMutexLabels(t *testing.T) {
	labels := mutexLabels(key())
	if got := labelValue(labels, resourceTypeLabel); got != "aggregateA" {
		t.Fatalf("resourceType = %q, want aggregateA", got)
	}
}
