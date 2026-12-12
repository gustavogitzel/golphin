package metrics

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventbus"
	"github.com/gustavogitzel/golphin/metrics"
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

type testAggregateID string

func (id testAggregateID) String() string        { return string(id) }
func (id testAggregateID) AggregateType() string { return "order" }

type testEvent struct {
	aggregateID golphin.AggregateID
	eventID     golphin.EventID
	eventType   string
	occurredOn  time.Time
	metadata    map[string]string
}

func (e testEvent) AggregateID() golphin.AggregateID { return e.aggregateID }
func (e testEvent) EventID() golphin.EventID         { return e.eventID }
func (e testEvent) EventType() string                { return e.eventType }
func (e testEvent) OccurredOn() time.Time            { return e.occurredOn }
func (e testEvent) Metadata() map[string]string      { return e.metadata }

func newTestEvent() testEvent {
	return testEvent{
		aggregateID: testAggregateID("1"),
		eventID:     golphin.NewEventID(),
		eventType:   "order_created",
		occurredOn:  time.Now(),
		metadata:    map[string]string{},
	}
}

func dispatchedEvent() eventbus.DispatchedEvent {
	return eventbus.DispatchedEvent{
		Event:        newTestEvent(),
		DispatchedOn: time.Now(),
		AggregateKey: golphin.AggregateKey{AggregateType: "order", AggregateID: "1"},
	}
}

func handledEvent() eventbus.HandledEvent {
	return eventbus.HandledEvent{
		Dispatched: dispatchedEvent(),
		HandledOn:  time.Now(),
	}
}

func TestTimingDispatcherMiddleware(t *testing.T) {
	meter := &recordingMeter{}
	mw := TimingDispatcherMiddleware(meter)

	wrapped := mw(func(_ context.Context, _ eventbus.DispatchedEvent) error {
		return nil
	})
	if err := wrapped(context.Background(), dispatchedEvent()); err != nil {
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

	wrapped := mw(func(_ context.Context, _ eventbus.DispatchedEvent) error {
		return nil
	})
	if err := wrapped(context.Background(), dispatchedEvent()); err != nil {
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

	wrapped := mw(func(_ context.Context, _ eventbus.DispatchedEvent) error {
		return errors.New("boom")
	})
	if err := wrapped(context.Background(), dispatchedEvent()); err == nil {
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

	wrapped := mw(func(_ context.Context, _ eventbus.HandledEvent) error {
		return nil
	})
	if err := wrapped(context.Background(), handledEvent()); err != nil {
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

	wrapped := mw(func(_ context.Context, _ eventbus.HandledEvent) error {
		return nil
	})
	if err := wrapped(context.Background(), handledEvent()); err != nil {
		t.Fatalf("wrapped handle: %v", err)
	}

	if len(meter.counters) != 2 {
		t.Fatalf("counters = %d, want 2", len(meter.counters))
	}
	if meter.counters[0] != handlerTotalCounter || meter.counters[1] != handlerSuccessCounter {
		t.Fatalf("counters = %v", meter.counters)
	}
}

type labeledEvent struct {
	testEvent
}

func (labeledEvent) MetricLabels() metrics.MetricLabels {
	return metrics.NewMetricLabels(metrics.MetricLabel{Name: "custom", Value: "v"})
}

func TestBaseLabelsExcludesCustom(t *testing.T) {
	event := dispatchedEvent()
	event.Event = labeledEvent{testEvent: newTestEvent()}

	labels := baseLabels(event)
	if labels.Len() != 2 {
		t.Fatalf("labels = %d, want 2 (aggregateType, event)", labels.Len())
	}
}
