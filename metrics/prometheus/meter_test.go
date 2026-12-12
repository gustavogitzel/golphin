package prometheus

import (
	"testing"
	"time"

	"github.com/gustavogitzel/golphin/metrics"
	prom "github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func orderLabels() metrics.MetricLabels {
	return metrics.NewMetricLabels(metrics.MetricLabel{Name: "aggregateType", Value: "order"})
}

func TestCounter(t *testing.T) {
	meter := NewMeter(prom.NewRegistry())
	counter := meter.Counter("orders_total", "help", orderLabels())
	counter.Inc()
	counter.Add(1.5)

	got := testutil.ToFloat64(counter.(prom.Counter))
	if got != 2.5 {
		t.Fatalf("counter = %v, want 2.5", got)
	}
}

func TestGauge(t *testing.T) {
	meter := NewMeter(prom.NewRegistry())
	gauge := meter.Gauge("orders_pending", "help", orderLabels())
	gauge.Set(3)
	gauge.Inc()
	gauge.Dec()

	got := testutil.ToFloat64(gauge.(prom.Gauge))
	if got != 3 {
		t.Fatalf("gauge = %v, want 3", got)
	}
}

func TestTimer(t *testing.T) {
	meter := NewMeter(prom.NewRegistry())
	timer := meter.Timer("orders_duration", "help", orderLabels())
	timer.Record(time.Second)
}

func TestReusesVec(t *testing.T) {
	registry := prom.NewRegistry()
	meter := NewMeter(registry)

	meter.Counter("orders_total", "help", orderLabels())
	// Same name + label names must reuse the vec (no duplicate registration).
	meter.Counter("orders_total", "help", orderLabels())

	if count := testutil.CollectAndCount(registry, "orders_total"); count != 1 {
		t.Fatalf("collected metrics = %d, want 1", count)
	}
}
