package order

import (
	"context"

	orderprojection "github.com/gustavogitzel/golphin/example/internal/projection"
)

// FindOrdersByCustomerQuery lists the order summaries of a customer, read from
// the order_summary projection (not the event store) — this is the "search by
// field" the projection enables that the snapshot cannot.
type FindOrdersByCustomerQuery struct {
	CustomerID string
}

// QueryType implements querybus.Query.
func (FindOrdersByCustomerQuery) QueryType() string { return "find_orders_by_customer" }

// FindOrdersByCustomerQueryHandler handles a FindOrdersByCustomerQuery.
type FindOrdersByCustomerQueryHandler struct {
	store *orderprojection.SummaryStore
}

// NewFindOrdersByCustomerQueryHandler builds the query handler.
func NewFindOrdersByCustomerQueryHandler(store *orderprojection.SummaryStore) *FindOrdersByCustomerQueryHandler {
	return &FindOrdersByCustomerQueryHandler{store: store}
}

// Handle returns the customer's order summaries.
func (h *FindOrdersByCustomerQueryHandler) Handle(ctx context.Context, query FindOrdersByCustomerQuery) (any, error) {
	return h.store.FindByCustomerID(ctx, query.CustomerID)
}
