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

// CancelOrderCommand cancels an order.
type CancelOrderCommand struct {
	CommandBase
}

func (c CancelOrderCommand) AggregateID() golphin.AggregateID { return c.OrderID }
func (c CancelOrderCommand) CommandID() commandbus.CommandID  { return c.CommandBase.CommandID }
func (c CancelOrderCommand) CreatedOn() time.Time             { return time.UnixMilli(c.CommandBase.CreatedOn) }
func (c CancelOrderCommand) Metadata() map[string]string      { return nil }

// NewCancelOrderCommand builds a CancelOrderCommand with a fresh command id and
// timestamp.
func NewCancelOrderCommand(orderID orderdomain.OrderID) CancelOrderCommand {
	return CancelOrderCommand{
		CommandBase: CommandBase{
			OrderID:   orderID,
			CommandID: commandbus.NewCommandID(),
			CreatedOn: time.Now().UnixMilli(),
		},
	}
}

// CancelOrderHandler handles a CancelOrderCommand. It only implements the
// business logic (HandleCommand); load + collect come from OrderCommandHandler.
type CancelOrderHandler struct {
	*OrderCommandHandler[CancelOrderCommand, any]
}

// NewCancelOrderHandler wires the handler (load-or-throw + collect) and the
// handleCommand step.
func NewCancelOrderHandler(
	repo *eventsourcing.EventSourcedRepository[orderdomain.OrderID, orderdomain.OrderEvent, orderdomain.Order],
	collect eventsourcing.CommandEventStreamCollector[orderdomain.OrderID, orderdomain.OrderEvent],
	m *mutex.Mutex,
) *CancelOrderHandler {
	load := func(ctx context.Context, cmd CancelOrderCommand) (*eventsourcing.EventSourcedInstance[orderdomain.OrderID, orderdomain.OrderEvent, orderdomain.Order], error) {
		instance, err := repo.Load(ctx, cmd.OrderID)
		if errors.Is(err, golphin.ErrAggregateNotFound) {
			return nil, fmt.Errorf("order %s not found", cmd.OrderID)
		}
		if err != nil {
			return nil, err
		}
		return instance, nil
	}
	h := &CancelOrderHandler{
		OrderCommandHandler: newOrderCommandHandler[CancelOrderCommand, any](collect, load, m, lockCustomerForPay),
	}
	h.HandleCommand = func(_ context.Context, _ CancelOrderCommand, instance *eventsourcing.EventSourcedInstance[orderdomain.OrderID, orderdomain.OrderEvent, orderdomain.Order]) (any, error) {
		*instance = instance.Mutate(func(o orderdomain.Order) orderdomain.Order {
			return o.Cancel()
		})
		return nil, nil
	}
	return h
}

// Compile-time interface compliance.
var _ commandbus.Command = CancelOrderCommand{}
