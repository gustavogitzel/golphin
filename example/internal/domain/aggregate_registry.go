// Package domain holds the aggregate registry of the example domain.
package domain

import (
	"github.com/gustavogitzel/golphin"
	orderdomain "github.com/gustavogitzel/golphin/example/internal/domain/order"
)

// NewAggregateRegistry registers the Order aggregate.
func NewAggregateRegistry() (*golphin.AggregateRegistry, error) {
	return golphin.NewAggregateRegistry(
		golphin.Register("order",
			func(s string) orderdomain.OrderID { return orderdomain.OrderID(s) },
		),
	)
}
