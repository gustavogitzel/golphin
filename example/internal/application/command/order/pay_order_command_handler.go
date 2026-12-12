package order

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/commandbus"
	"github.com/gustavogitzel/golphin/eventsourcing"
	orderdomain "github.com/gustavogitzel/golphin/example/internal/domain/order"
	"github.com/gustavogitzel/golphin/mutex"
)

// PayOrderCommand pays an order.
type PayOrderCommand struct {
	CommandBase
}

func (c PayOrderCommand) AggregateID() golphin.AggregateID { return c.OrderID }
func (c PayOrderCommand) CommandID() commandbus.CommandID  { return c.CommandBase.CommandID }
func (c PayOrderCommand) CreatedOn() time.Time             { return time.UnixMilli(c.CommandBase.CreatedOn) }
func (c PayOrderCommand) Metadata() map[string]string      { return nil }

// NewPayOrderCommand builds a PayOrderCommand with a fresh command id and
// timestamp.
func NewPayOrderCommand(orderID orderdomain.OrderID) PayOrderCommand {
	return PayOrderCommand{
		CommandBase: CommandBase{
			OrderID:   orderID,
			CommandID: commandbus.NewCommandID(),
			CreatedOn: time.Now().UnixMilli(),
		},
	}
}

// PayOrderHandler handles a PayOrderCommand. It only implements the business
// logic (HandleCommand); load + collect come from OrderCommandHandler.
type PayOrderHandler struct {
	*OrderCommandHandler[PayOrderCommand, any]
}

// NewPayOrderHandler wires the handler (load-or-throw + collect) and the
// handleCommand step. The mutation+collect step is wrapped in a
// customer-scoped distributed lock (on top of the aggregate lock the command
// bus middleware applies).
func NewPayOrderHandler(
	repo *eventsourcing.EventSourcedRepository[orderdomain.OrderID, orderdomain.OrderEvent, orderdomain.Order],
	collect eventsourcing.CommandEventStreamCollector[orderdomain.OrderID, orderdomain.OrderEvent],
	m *mutex.Mutex,
) *PayOrderHandler {
	load := func(ctx context.Context, cmd PayOrderCommand) (*eventsourcing.EventSourcedInstance[orderdomain.OrderID, orderdomain.OrderEvent, orderdomain.Order], error) {
		instance, err := repo.Load(ctx, cmd.OrderID)
		if errors.Is(err, golphin.ErrAggregateNotFound) {
			return nil, fmt.Errorf("order %s not found", cmd.OrderID)
		}
		if err != nil {
			return nil, err
		}
		return instance, nil
	}
	h := &PayOrderHandler{
		OrderCommandHandler: newOrderCommandHandler[PayOrderCommand, any](collect, load, m, lockCustomerForPay),
	}
	h.HandleCommand = func(_ context.Context, _ PayOrderCommand, instance *eventsourcing.EventSourcedInstance[orderdomain.OrderID, orderdomain.OrderEvent, orderdomain.Order]) (any, error) {
		*instance = instance.Mutate(func(o orderdomain.Order) orderdomain.Order {
			return o.Pay()
		})
		return nil, nil
	}
	// pay_order dispatches its events right after handling (before
	// collecting/persisting the changes), for async persistence. DispatchTargets
	// defaults to AllDispatchTargets (event stream bus + event bus).
	h.DispatchingBehavior = func(PayOrderCommand) eventsourcing.DispatcherBehavior {
		return eventsourcing.AfterHandleCommand
	}
	return h
}

// lockCustomerForPay derives the customer lock source from the loaded order:
// paying an order serializes on its customer, so two orders of the same customer
// cannot pay concurrently (the aggregate lock already serializes per order id).
func lockCustomerForPay(order orderdomain.Order) (orderdomain.CustomerID, bool) {
	if order.CustomerID == "" {
		return "", false
	}
	return order.CustomerID, true
}

// Compile-time interface compliance.
var _ commandbus.Command = PayOrderCommand{}
