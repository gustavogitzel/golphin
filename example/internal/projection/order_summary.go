package projection

import (
	"context"

	"github.com/gustavogitzel/golphin"
	orderdomain "github.com/gustavogitzel/golphin/example/internal/domain/order"
	golphinprojection "github.com/gustavogitzel/golphin/projection"
)

// OrderSummaryProjection folds the Order event stream into the order_summary
// read model (one row per order, queryable by customer). Apply is idempotent via
// the SummaryStore's last_version guard: the same stream version may be applied
// more than once under at-least-once delivery or replay.
type OrderSummaryProjection struct {
	store *SummaryStore
}

// NewOrderSummaryProjection builds the projection.
func NewOrderSummaryProjection(store *SummaryStore) *OrderSummaryProjection {
	return &OrderSummaryProjection{store: store}
}

// Apply reads the current summary, folds the stream version's events onto it and
// upserts the result with a version guard. The read-modify-write preserves
// fields the events don't mention (e.g. the amount set by OrderCreated survives
// OrderPaid/OrderCancelled), while the version guard makes re-application under
// at-least-once and replay idempotent.
func (p *OrderSummaryProjection) Apply(ctx context.Context, esv golphin.EventStreamVersion[orderdomain.OrderID, orderdomain.OrderEvent]) error {
	current, err := p.store.FindByAggregateID(ctx, esv.AggregateID.String())
	if err != nil {
		return err
	}
	return p.store.Upsert(ctx, fold(current, esv))
}

// fold applies the events of a stream version onto a base summary, preserving
// fields the events do not carry, and stamps the resulting version.
func fold(base Summary, esv golphin.EventStreamVersion[orderdomain.OrderID, orderdomain.OrderEvent]) Summary {
	summary := base
	summary.AggregateID = esv.AggregateID.String()
	summary.LastVersion = esv.Version.ToInt64()
	for _, event := range esv.Events {
		switch e := event.(type) {
		case orderdomain.OrderCreated:
			summary.CustomerID = e.CustomerID.String()
			summary.Amount = e.Amount
			summary.Status = "created"
		case orderdomain.OrderPaid:
			summary.Status = "paid"
		case orderdomain.OrderCancelled:
			summary.Status = "cancelled"
		}
	}
	return summary
}

// Compile-time interface compliance.
var _ golphinprojection.Projection[orderdomain.OrderID, orderdomain.OrderEvent] = (*OrderSummaryProjection)(nil)
