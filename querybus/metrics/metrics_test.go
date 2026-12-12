package metrics

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin/metrics"
	"github.com/gustavogitzel/golphin/querybus"
)

type recordingMeter struct {
	counters []string
	timers   []string
}

func (m *recordingMeter) Counter(name, _ string, _ metrics.MetricLabels) metrics.Counter {
	m.counters = append(m.counters, name)
	return metrics.NoopCounter{}
}

func (m *recordingMeter) Gauge(name, _ string, _ metrics.MetricLabels) metrics.Gauge {
	return metrics.NoopGauge{}
}

func (m *recordingMeter) Timer(name, _ string, _ metrics.MetricLabels) metrics.Timer {
	m.timers = append(m.timers, name)
	return metrics.NoopTimer{}
}

type testQuery struct {
	queryType string
}

func (q testQuery) QueryType() string { return q.queryType }

func newTestQuery() testQuery {
	return testQuery{queryType: "find_order"}
}

func dispatchedQuery() querybus.DispatchedQuery {
	return querybus.DispatchedQuery{
		Query:        newTestQuery(),
		DispatchedOn: time.Now(),
	}
}

func handledQuery() querybus.HandledQuery {
	return querybus.HandledQuery{
		Dispatched: dispatchedQuery(),
		HandledOn:  time.Now(),
	}
}

func TestTimingDispatcherMiddleware(t *testing.T) {
	meter := &recordingMeter{}
	mw := TimingDispatcherMiddleware(meter)

	wrapped := mw(func(_ context.Context, _ querybus.DispatchedQuery) (any, error) {
		return nil, nil
	})
	if _, err := wrapped(context.Background(), dispatchedQuery()); err != nil {
		t.Fatalf("wrapped dispatch: %v", err)
	}

	if len(meter.timers) != 2 {
		t.Fatalf("timers = %d, want 2", len(meter.timers))
	}
	if meter.timers[0] != dispatcherDelayTimer || meter.timers[1] != dispatcherTotalTimer {
		t.Fatalf("timers = %v", meter.timers)
	}
}

func TestCountingDispatcherMiddlewareSuccess(t *testing.T) {
	meter := &recordingMeter{}
	mw := CountingDispatcherMiddleware(meter)

	wrapped := mw(func(_ context.Context, _ querybus.DispatchedQuery) (any, error) {
		return "ok", nil
	})
	if _, err := wrapped(context.Background(), dispatchedQuery()); err != nil {
		t.Fatalf("wrapped dispatch: %v", err)
	}

	if len(meter.counters) != 2 {
		t.Fatalf("counters = %d, want 2", len(meter.counters))
	}
	if meter.counters[0] != dispatcherTotalCounter || meter.counters[1] != dispatcherSuccessCounter {
		t.Fatalf("counters = %v", meter.counters)
	}
}

func TestCountingDispatcherMiddlewareError(t *testing.T) {
	meter := &recordingMeter{}
	mw := CountingDispatcherMiddleware(meter)

	wrapped := mw(func(_ context.Context, _ querybus.DispatchedQuery) (any, error) {
		return nil, errors.New("boom")
	})
	if _, err := wrapped(context.Background(), dispatchedQuery()); err == nil {
		t.Fatal("expected error to propagate")
	}

	if len(meter.counters) != 2 {
		t.Fatalf("counters = %d, want 2", len(meter.counters))
	}
	if meter.counters[0] != dispatcherTotalCounter || meter.counters[1] != dispatcherFailedCounter {
		t.Fatalf("counters = %v", meter.counters)
	}
}

func TestTimingHandlerMiddleware(t *testing.T) {
	meter := &recordingMeter{}
	mw := TimingHandlerMiddleware(meter)

	wrapped := mw(func(_ context.Context, _ querybus.HandledQuery) (any, error) {
		return nil, nil
	})
	if _, err := wrapped(context.Background(), handledQuery()); err != nil {
		t.Fatalf("wrapped handle: %v", err)
	}

	if len(meter.timers) != 2 {
		t.Fatalf("timers = %d, want 2", len(meter.timers))
	}
	if meter.timers[0] != handlerDelayTimer || meter.timers[1] != handlerTotalTimer {
		t.Fatalf("timers = %v", meter.timers)
	}
}

func TestCountingHandlerMiddleware(t *testing.T) {
	meter := &recordingMeter{}
	mw := CountingHandlerMiddleware(meter)

	wrapped := mw(func(_ context.Context, _ querybus.HandledQuery) (any, error) {
		return "ok", nil
	})
	if _, err := wrapped(context.Background(), handledQuery()); err != nil {
		t.Fatalf("wrapped handle: %v", err)
	}

	if len(meter.counters) != 2 {
		t.Fatalf("counters = %d, want 2", len(meter.counters))
	}
	if meter.counters[0] != handlerTotalCounter || meter.counters[1] != handlerSuccessCounter {
		t.Fatalf("counters = %v", meter.counters)
	}
}

type labeledQuery struct {
	testQuery
}

func (labeledQuery) MetricLabels() metrics.MetricLabels {
	return metrics.NewMetricLabels(metrics.MetricLabel{Name: "custom", Value: "v"})
}

func TestBaseLabelsExcludesCustom(t *testing.T) {
	q := dispatchedQuery()
	q.Query = labeledQuery{testQuery: newTestQuery()}

	labels := baseLabels(q)
	if labels.Len() != 1 {
		t.Fatalf("labels = %d, want 1 (query)", labels.Len())
	}
}
