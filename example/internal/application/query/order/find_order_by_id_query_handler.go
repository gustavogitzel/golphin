// Package order is the Order bounded context's query side.
package order

import (
	"context"
	"errors"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventsourcing"
	orderdomain "github.com/gustavogitzel/golphin/example/internal/domain/order"
)

// FindOrderByIdQuery reads the current state of an order.
type FindOrderByIdQuery struct {
	OrderID string
}

// QueryType implements querybus.Query.
func (FindOrderByIdQuery) QueryType() string { return "get_order" }

// FindOrderByIdQueryHandler handles a FindOrderByIdQuery.
type FindOrderByIdQueryHandler struct {
	repo *eventsourcing.EventSourcedRepository[orderdomain.OrderID, orderdomain.OrderEvent, orderdomain.Order]
}

// NewFindOrderByIdQueryHandler builds the query handler.
func NewFindOrderByIdQueryHandler(repo *eventsourcing.EventSourcedRepository[orderdomain.OrderID, orderdomain.OrderEvent, orderdomain.Order]) *FindOrderByIdQueryHandler {
	return &FindOrderByIdQueryHandler{repo: repo}
}

// Handle returns the current order state, or nil when it does not exist.
func (h *FindOrderByIdQueryHandler) Handle(ctx context.Context, query FindOrderByIdQuery) (any, error) {
	instance, err := h.repo.Load(ctx, orderdomain.OrderID(query.OrderID))
	if errors.Is(err, golphin.ErrAggregateNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	root := instance.Root
	return &root, nil
}
