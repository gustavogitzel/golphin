package metrics

import "testing"

// Compile-time check: NoopMeter satisfies Meter.
var _ Meter = NoopMeter{}

func TestNoopMeter(t *testing.T) {
	counter := Noop.Counter("c", "d", MetricLabels{})
	counter.Inc()
	counter.Add(1.5)

	gauge := Noop.Gauge("g", "d", MetricLabels{})
	gauge.Set(1)
	gauge.Inc()
	gauge.Dec()

	timer := Noop.Timer("t", "d", MetricLabels{})
	timer.Record(0)
}
