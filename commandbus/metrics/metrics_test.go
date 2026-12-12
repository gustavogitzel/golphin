package metrics

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/commandbus"
	"github.com/gustavogitzel/golphin/metrics"
	prometheusmetrics "github.com/gustavogitzel/golphin/metrics/prometheus"
	"github.com/prometheus/client_golang/prometheus"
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

type testCommand struct {
	aggregateID golphin.AggregateID
	commandID   commandbus.CommandID
	commandType string
	createdOn   time.Time
	metadata    map[string]string
}

func (c testCommand) AggregateID() golphin.AggregateID { return c.aggregateID }
func (c testCommand) CommandID() commandbus.CommandID  { return c.commandID }
func (c testCommand) CommandType() string              { return c.commandType }
func (c testCommand) CreatedOn() time.Time             { return c.createdOn }
func (c testCommand) Metadata() map[string]string      { return c.metadata }

func newTestCommand() testCommand {
	return testCommand{
		aggregateID: testAggregateID("1"),
		commandID:   commandbus.NewCommandID(),
		commandType: "create_order",
		createdOn:   time.Now(),
		metadata:    map[string]string{},
	}
}

func dispatchedCommand() commandbus.DispatchedCommand {
	return commandbus.DispatchedCommand{
		Command:           newTestCommand(),
		DispatchedOn:      time.Now(),
		AggregateMetadata: golphin.AggregateMetadata{Name: "order"},
	}
}

func handledCommand() commandbus.HandledCommand {
	return commandbus.HandledCommand{
		Dispatched: dispatchedCommand(),
		HandledOn:  time.Now(),
	}
}

func TestTimingDispatcherMiddleware(t *testing.T) {
	meter := &recordingMeter{}
	mw := TimingDispatcherMiddleware(meter)

	wrapped := mw(func(_ context.Context, _ commandbus.DispatchedCommand) (any, error) {
		return nil, nil
	})
	if _, err := wrapped(context.Background(), dispatchedCommand()); err != nil {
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

	wrapped := mw(func(_ context.Context, _ commandbus.DispatchedCommand) (any, error) {
		return "ok", nil
	})
	if _, err := wrapped(context.Background(), dispatchedCommand()); err != nil {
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

	wrapped := mw(func(_ context.Context, _ commandbus.DispatchedCommand) (any, error) {
		return nil, errors.New("boom")
	})
	if _, err := wrapped(context.Background(), dispatchedCommand()); err == nil {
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

	wrapped := mw(func(_ context.Context, _ commandbus.HandledCommand) (any, error) {
		return nil, nil
	})
	if _, err := wrapped(context.Background(), handledCommand()); err != nil {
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

	wrapped := mw(func(_ context.Context, _ commandbus.HandledCommand) (any, error) {
		return "ok", nil
	})
	if _, err := wrapped(context.Background(), handledCommand()); err != nil {
		t.Fatalf("wrapped handle: %v", err)
	}

	if len(meter.counters) != 2 {
		t.Fatalf("counters = %d, want 2", len(meter.counters))
	}
	if meter.counters[0] != handlerTotalCounter || meter.counters[1] != handlerSuccessCounter {
		t.Fatalf("counters = %v", meter.counters)
	}
}

type labeledCommand struct {
	testCommand
}

func (labeledCommand) MetricLabels() metrics.MetricLabels {
	return metrics.NewMetricLabels(metrics.MetricLabel{Name: "custom", Value: "v"})
}

func TestBaseLabelsExcludesCustom(t *testing.T) {
	cmd := dispatchedCommand()
	cmd.Command = labeledCommand{testCommand: newTestCommand()}

	labels := baseLabels(cmd)
	if labels.Len() != 2 {
		t.Fatalf("labels = %d, want 2 (aggregateType, command)", labels.Len())
	}
}

// TestHandlerMetricsFixedLabelsAcrossCommandTypes is the regression test for the
// Prometheus MustRegister panic: the handler metrics must keep a fixed label
// set regardless of whether the command implements MetricLabelProvider.
func TestHandlerMetricsFixedLabelsAcrossCommandTypes(t *testing.T) {
	meter := prometheusmetrics.NewMeter(prometheus.NewRegistry())
	timing := TimingHandlerMiddleware(meter)
	counting := CountingHandlerMiddleware(meter)

	wrap := func(next commandbus.HandleFunc) commandbus.HandleFunc {
		return timing(counting(next))
	}
	exec := wrap(func(_ context.Context, _ commandbus.HandledCommand) (any, error) {
		return nil, nil
	})

	// Command WITH custom labels first, then a command WITHOUT them. The second
	// dispatch used to panic because baseLabels produced a different label set.
	withCustom := handledCommand()
	withCustom.Dispatched.Command = labeledCommand{testCommand: newTestCommand()}
	withoutCustom := handledCommand()

	for _, c := range []commandbus.HandledCommand{withCustom, withoutCustom} {
		if _, err := exec(context.Background(), c); err != nil {
			t.Fatalf("handle: %v", err)
		}
	}
}

// TestDispatcherMetricsFixedLabelsAcrossCommandTypes is the dispatcher-side
// regression test for the same Prometheus MustRegister panic.
func TestDispatcherMetricsFixedLabelsAcrossCommandTypes(t *testing.T) {
	meter := prometheusmetrics.NewMeter(prometheus.NewRegistry())
	timing := TimingDispatcherMiddleware(meter)
	counting := CountingDispatcherMiddleware(meter)

	exec := func(c commandbus.DispatchedCommand) error {
		wrapped := timing(counting(func(_ context.Context, _ commandbus.DispatchedCommand) (any, error) {
			return nil, nil
		}))
		_, err := wrapped(context.Background(), c)
		return err
	}

	withCustom := dispatchedCommand()
	withCustom.Command = labeledCommand{testCommand: newTestCommand()}
	withoutCustom := dispatchedCommand()

	for _, c := range []commandbus.DispatchedCommand{withCustom, withoutCustom} {
		if err := exec(c); err != nil {
			t.Fatalf("dispatch: %v", err)
		}
	}
}
