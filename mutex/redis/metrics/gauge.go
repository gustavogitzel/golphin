package metrics

import "github.com/gustavogitzel/golphin/metrics"

const (
	availableConnectionsGauge   = "golphin.mutex.redis.connections.available.gauge"
	unavailableConnectionsGauge = "golphin.mutex.redis.connections.unavailable.gauge"
)

// ConnectionGauge reports the number of available and unavailable Redis
// connections as gauges.
type ConnectionGauge struct {
	meter metrics.Meter
}

// NewConnectionGauge builds a ConnectionGauge.
func NewConnectionGauge(meter metrics.Meter) *ConnectionGauge {
	return &ConnectionGauge{meter: meter}
}

// SetAvailable sets the available-connections gauge.
func (g *ConnectionGauge) SetAvailable(availableConnections int) {
	g.meter.Gauge(availableConnectionsGauge, "Mutex Redis connections available gauge", metrics.NewMetricLabels()).Set(float64(availableConnections))
}

// SetUnavailable sets the unavailable-connections gauge.
func (g *ConnectionGauge) SetUnavailable(unavailableConnections int) {
	g.meter.Gauge(unavailableConnectionsGauge, "Mutex Redis connections unavailable gauge", metrics.NewMetricLabels()).Set(float64(unavailableConnections))
}
