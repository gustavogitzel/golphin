package order

import (
	"strconv"

	"github.com/gustavogitzel/golphin/metrics"
)

// OrderMetricLabel names the custom metric labels contributed by the Order
// bounded context. The
// aggregate root, its events and its commands implement
// metrics.MetricLabelProvider so the buses merge these labels into their timers
// and counters.
type OrderMetricLabel string

const (
	CustomerLabel OrderMetricLabel = "customerId"
	StatusLabel   OrderMetricLabel = "status"
	AmountLabel   OrderMetricLabel = "amount"
)

// MetricLabels implements metrics.MetricLabelProvider for the aggregate root.
// It is picked up by the snapshot bus metrics (the root is the snapshot).
func (o Order) MetricLabels() metrics.MetricLabels {
	return metrics.NewMetricLabels(
		metrics.MetricLabel{Name: string(CustomerLabel), Value: o.CustomerID.String()},
		metrics.MetricLabel{Name: string(StatusLabel), Value: o.Status},
	)
}

// MetricLabels implements metrics.MetricLabelProvider for the OrderCreated
// event (picked up by the event bus metrics).
func (e OrderCreated) MetricLabels() metrics.MetricLabels {
	return metrics.NewMetricLabels(
		metrics.MetricLabel{Name: string(CustomerLabel), Value: e.CustomerID.String()},
		metrics.MetricLabel{Name: string(AmountLabel), Value: strconv.Itoa(e.Amount)},
	)
}

// MetricLabels implements metrics.MetricLabelProvider for the OrderPaid event.
func (e OrderPaid) MetricLabels() metrics.MetricLabels {
	return metrics.NewMetricLabels(
		metrics.MetricLabel{Name: string(CustomerLabel), Value: e.CustomerID.String()},
	)
}

// Compile-time interface compliance.
var (
	_ metrics.MetricLabelProvider = Order{}
	_ metrics.MetricLabelProvider = OrderCreated{}
	_ metrics.MetricLabelProvider = OrderPaid{}
)
