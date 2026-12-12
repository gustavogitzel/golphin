package order

import (
	"context"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventsourcing"
)

// AggregateRepository adapts the event-sourced repository to the
// golphin.AggregateRepository[OrderID, Order] interface consumed by the
// snapshotter threshold (the snapshot deployment).
type AggregateRepository struct {
	repo *eventsourcing.EventSourcedRepository[OrderID, OrderEvent, Order]
}

// NewAggregateRepository builds the snapshotter-facing repository adapter.
func NewAggregateRepository(repo *eventsourcing.EventSourcedRepository[OrderID, OrderEvent, Order]) *AggregateRepository {
	return &AggregateRepository{repo: repo}
}

// Load loads the aggregate at its latest version.
func (a *AggregateRepository) Load(ctx context.Context, id OrderID) (golphin.AggregateInstance[OrderID, Order], error) {
	inst, err := a.repo.Load(ctx, id)
	if err != nil {
		return golphin.AggregateInstance[OrderID, Order]{}, err
	}
	return golphin.AggregateInstance[OrderID, Order]{Root: inst.Root, Version: inst.Version}, nil
}

// LoadVersion loads the aggregate at a specific version.
func (a *AggregateRepository) LoadVersion(ctx context.Context, id OrderID, version golphin.Version) (golphin.AggregateInstance[OrderID, Order], error) {
	inst, err := a.repo.LoadVersion(ctx, id, version)
	if err != nil {
		return golphin.AggregateInstance[OrderID, Order]{}, err
	}
	return golphin.AggregateInstance[OrderID, Order]{Root: inst.Root, Version: inst.Version}, nil
}

// Compile-time interface compliance.
var _ golphin.AggregateRepository[OrderID, Order] = (*AggregateRepository)(nil)
