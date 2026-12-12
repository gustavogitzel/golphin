package order

import (
	"strconv"

	orderdomain "github.com/gustavogitzel/golphin/example/internal/domain/order"
	"github.com/gustavogitzel/golphin/metrics"
)

// MetricLabels implements metrics.MetricLabelProvider for CreateOrderCommand.
// It is picked up by the command bus metrics and merged on top of the built-in
// aggregateType/command labels.
func (c CreateOrderCommand) MetricLabels() metrics.MetricLabels {
	return metrics.NewMetricLabels(
		metrics.MetricLabel{Name: string(orderdomain.CustomerLabel), Value: c.CustomerID.String()},
		metrics.MetricLabel{Name: string(orderdomain.AmountLabel), Value: strconv.Itoa(c.Amount)},
	)
}

// Compile-time interface compliance.
var _ metrics.MetricLabelProvider = CreateOrderCommand{}
