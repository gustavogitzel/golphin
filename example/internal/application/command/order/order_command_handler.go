// Package order is the Order bounded context's command side: commands and their
// handlers.
package order

import (
	"context"
	"time"

	"github.com/gustavogitzel/golphin/commandbus"
	"github.com/gustavogitzel/golphin/eventsourcing"
	orderdomain "github.com/gustavogitzel/golphin/example/internal/domain/order"
	"github.com/gustavogitzel/golphin/mutex"
)

// CommandBase holds the shared command fields, embedded by each concrete
// command. hamba/avro flattens anonymous embedded structs. It is exported so
// serialization adapters (Avro, Jackson) can reconstruct commands from their
// wire form.
type CommandBase struct {
	OrderID   orderdomain.OrderID  `avro:"orderId"`
	CommandID commandbus.CommandID `avro:"commandId"`
	CreatedOn int64                `avro:"createdOn"`
}

// OrderCommandHandler is the base for Order command handlers: it wires the load
// (load-or-throw for updates, create-fresh for creates) and the collect, so
// concrete handlers only implement the business logic (HandleCommand).
type OrderCommandHandler[C commandbus.Command, R any] struct {
	*eventsourcing.EventSourcedCommandHandler[C, R, orderdomain.OrderID, orderdomain.OrderEvent, orderdomain.Order]
	mutex        *mutex.Mutex
	lockCustomer func(orderdomain.Order) (orderdomain.CustomerID, bool)
}

// MutexHandlerConfig serializes concurrent command execution per aggregate via a
// distributed lock (ttl = 10s, continueWithUnexpectedError = true).
func (h *OrderCommandHandler[C, R]) MutexConfig() commandbus.MutexHandlerConfig {
	return commandbus.MutexHandlerConfig{
		TTL:                         10 * time.Second,
		ContinueWithUnexpectedError: true,
	}
}

// newOrderCommandHandler builds the base with the given load strategy and the
// shared collector. When a mutex and a customer lock source are supplied, the
// mutation+collect step is wrapped in a customer-scoped distributed lock (see
// around).handle.
func newOrderCommandHandler[C commandbus.Command, R any](
	collect eventsourcing.CommandEventStreamCollector[orderdomain.OrderID, orderdomain.OrderEvent],
	load func(context.Context, C) (*eventsourcing.EventSourcedInstance[orderdomain.OrderID, orderdomain.OrderEvent, orderdomain.Order], error),
	m *mutex.Mutex,
	lockCustomer func(orderdomain.Order) (orderdomain.CustomerID, bool),
) *OrderCommandHandler[C, R] {
	h := &OrderCommandHandler[C, R]{
		EventSourcedCommandHandler: &eventsourcing.EventSourcedCommandHandler[C, R, orderdomain.OrderID, orderdomain.OrderEvent, orderdomain.Order]{
			Load:    load,
			Collect: collect,
		},
		mutex:        m,
		lockCustomer: lockCustomer,
	}
	h.Around = h.around
	return h
}

// around wraps the mutation+collect step in a customer-scoped distributed lock
// when a lock source is declared. handle: lockPaymentSource(...) ?: withPaymentSourceLock
// around handleCommand.
func (h *OrderCommandHandler[C, R]) around(
	ctx context.Context,
	command C,
	instance *eventsourcing.EventSourcedInstance[orderdomain.OrderID, orderdomain.OrderEvent, orderdomain.Order],
	next func(context.Context) (R, error),
) (R, error) {
	if h.mutex == nil || h.lockCustomer == nil {
		return next(ctx)
	}
	customerID, ok := h.lockCustomer(instance.Root)
	if !ok {
		return next(ctx)
	}
	return (OrderMutex{mutex: h.mutex}).withCustomerLock(ctx, customerID, next)
}
