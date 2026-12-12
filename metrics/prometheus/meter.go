package prometheus

import (
	"strings"
	"sync"
	"time"

	"github.com/gustavogitzel/golphin/metrics"
	prom "github.com/prometheus/client_golang/prometheus"
)

// Meter adapts a prometheus.Registerer to the metrics.Meter facade.
// Metrics are registered as *Vec (one per unique name + label-name set) and
// resolved per call via WithLabelValues. The same metric name must always be
// used with the same set of label names (Prometheus cardinality constraint).
// Access to the vec caches is serialized by mu so concurrent subscribers can
// safely resolve the same metric without racing on MustRegister (which panics
// on duplicate registration), mirroring Koffee's ConcurrentHashMap pattern in
// GaugeMetric.of.
type Meter struct {
	registerer prom.Registerer
	mu         sync.Mutex
	counters   map[string]*prom.CounterVec
	gauges     map[string]*prom.GaugeVec
	timers     map[string]*prom.HistogramVec
}

// NewMeter builds a Meter backed by the given registerer (e.g.
// prometheus.NewRegistry() or prometheus.DefaultRegisterer).
func NewMeter(registerer prom.Registerer) *Meter {
	return &Meter{
		registerer: registerer,
		counters:   map[string]*prom.CounterVec{},
		gauges:     map[string]*prom.GaugeVec{},
		timers:     map[string]*prom.HistogramVec{},
	}
}

// Counter returns a metrics.Counter bound to the given labels.
func (m *Meter) Counter(name, description string, labels metrics.MetricLabels) metrics.Counter {
	return m.counterVec(name, description, labels).WithLabelValues(labelValues(labels)...)
}

// Gauge returns a metrics.Gauge bound to the given labels.
func (m *Meter) Gauge(name, description string, labels metrics.MetricLabels) metrics.Gauge {
	return m.gaugeVec(name, description, labels).WithLabelValues(labelValues(labels)...)
}

// Timer returns a metrics.Timer bound to the given labels.
func (m *Meter) Timer(name, description string, labels metrics.MetricLabels) metrics.Timer {
	return &timer{observer: m.timerVec(name, description, labels).WithLabelValues(labelValues(labels)...)}
}

func (m *Meter) counterVec(name, description string, labels metrics.MetricLabels) *prom.CounterVec {
	key := vecKey(name, labels)
	m.mu.Lock()
	defer m.mu.Unlock()
	if vec, ok := m.counters[key]; ok {
		return vec
	}
	vec := prom.NewCounterVec(prom.CounterOpts{Name: name, Help: description}, labelNames(labels))
	m.registerer.MustRegister(vec)
	m.counters[key] = vec
	return vec
}

func (m *Meter) gaugeVec(name, description string, labels metrics.MetricLabels) *prom.GaugeVec {
	key := vecKey(name, labels)
	m.mu.Lock()
	defer m.mu.Unlock()
	if vec, ok := m.gauges[key]; ok {
		return vec
	}
	vec := prom.NewGaugeVec(prom.GaugeOpts{Name: name, Help: description}, labelNames(labels))
	m.registerer.MustRegister(vec)
	m.gauges[key] = vec
	return vec
}

func (m *Meter) timerVec(name, description string, labels metrics.MetricLabels) *prom.HistogramVec {
	key := vecKey(name, labels)
	m.mu.Lock()
	defer m.mu.Unlock()
	if vec, ok := m.timers[key]; ok {
		return vec
	}
	vec := prom.NewHistogramVec(prom.HistogramOpts{Name: name, Help: description}, labelNames(labels))
	m.registerer.MustRegister(vec)
	m.timers[key] = vec
	return vec
}

// timer adapts prometheus.Observer to metrics.Timer.
type timer struct {
	observer prom.Observer
}

func (t *timer) Record(d time.Duration) { t.observer.Observe(d.Seconds()) }

func labelNames(labels metrics.MetricLabels) []string {
	out := make([]string, labels.Len())
	for i, l := range labels.Labels() {
		out[i] = l.Name
	}
	return out
}

func labelValues(labels metrics.MetricLabels) []string {
	out := make([]string, labels.Len())
	for i, l := range labels.Labels() {
		out[i] = l.Value
	}
	return out
}

func vecKey(name string, labels metrics.MetricLabels) string {
	return name + "[" + strings.Join(labelNames(labels), ",") + "]"
}
