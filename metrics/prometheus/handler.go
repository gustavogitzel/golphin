package prometheus

import (
	"net/http"

	prom "github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Handler returns an http.Handler serving the Prometheus text exposition format
// for the metrics registered on the given gatherer. It is the endpoint exposed
// by the bootstrap when metrics are enabled (see app.WithPrometheus).
func Handler(gatherer prom.Gatherer) http.Handler {
	return promhttp.HandlerFor(gatherer, promhttp.HandlerOpts{})
}
