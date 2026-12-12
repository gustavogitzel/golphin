package metrics

import "time"

// NoopMeter is a Meter that discards all metrics. It is the default when no
// real backend is configured, and is useful in tests.
type NoopMeter struct{}

// Noop is a Meter that discards all metrics.
var Noop Meter = NoopMeter{}

func (NoopMeter) Counter(string, string, MetricLabels) Counter { return NoopCounter{} }
func (NoopMeter) Gauge(string, string, MetricLabels) Gauge     { return NoopGauge{} }
func (NoopMeter) Timer(string, string, MetricLabels) Timer     { return NoopTimer{} }

// NoopCounter is a Counter that discards increments.
type NoopCounter struct{}

func (NoopCounter) Inc()        {}
func (NoopCounter) Add(float64) {}

// NoopGauge is a Gauge that discards sets.
type NoopGauge struct{}

func (NoopGauge) Set(float64) {}
func (NoopGauge) Inc()        {}
func (NoopGauge) Dec()        {}

// NoopTimer is a Timer that discards records.
type NoopTimer struct{}

func (NoopTimer) Record(time.Duration) {}
