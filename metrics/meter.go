package metrics

import "time"

// Meter is the metrics facade. Like logging.Logger, it abstracts the backend:
// adapt your metrics backend (Prometheus, Datadog, ...) to it, or use Noop.
type Meter interface {
	Counter(name, description string, labels MetricLabels) Counter
	Gauge(name, description string, labels MetricLabels) Gauge
	Timer(name, description string, labels MetricLabels) Timer
}

// Counter is a monotonically increasing counter.
type Counter interface {
	Inc()
	Add(amount float64)
}

// Gauge is a value that can go up and down.
type Gauge interface {
	Set(value float64)
	Inc()
	Dec()
}

// Timer records durations.
type Timer interface {
	Record(duration time.Duration)
}
