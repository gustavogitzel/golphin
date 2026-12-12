package order

import (
	"context"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/commandbus"
	"github.com/gustavogitzel/golphin/eventsourcing"
	orderdomain "github.com/gustavogitzel/golphin/example/internal/domain/order"
)

// CreateOrderCommand creates an order.
type CreateOrderCommand struct {
	CommandBase
	CustomerID orderdomain.CustomerID `avro:"customerId"`
	Amount     int                    `avro:"amount"`
}

func (c CreateOrderCommand) AggregateID() golphin.AggregateID { return c.OrderID }
func (c CreateOrderCommand) CommandID() commandbus.CommandID  { return c.CommandBase.CommandID }
func (c CreateOrderCommand) CreatedOn() time.Time             { return time.UnixMilli(c.CommandBase.CreatedOn) }
func (c CreateOrderCommand) Metadata() map[string]string      { return nil }

// NewCreateOrderCommand builds a CreateOrderCommand with a fresh command id and
// timestamp.
func NewCreateOrderCommand(orderID orderdomain.OrderID, customerID orderdomain.CustomerID, amount int) CreateOrderCommand {
	return CreateOrderCommand{
		CommandBase: CommandBase{
			OrderID:   orderID,
			CommandID: commandbus.NewCommandID(),
			CreatedOn: time.Now().UnixMilli(),
		},
		CustomerID: customerID,
		Amount:     amount,
	}
}

// CreateOrderHandler handles a CreateOrderCommand. It only implements the
// business logic (HandleCommand); load + collect come from OrderCommandHandler.
type CreateOrderHandler struct {
	*OrderCommandHandler[CreateOrderCommand, any]
}

// NewCreateOrderHandler wires the handler. The create event (OrderCreated) is
// applied in the load (a fresh aggregate.loadAggregate), so handleCommand is a no-op.
func NewCreateOrderHandler(
	repo *eventsourcing.EventSourcedRepository[orderdomain.OrderID, orderdomain.OrderEvent, orderdomain.Order],
	collect eventsourcing.CommandEventStreamCollector[orderdomain.OrderID, orderdomain.OrderEvent],
) *CreateOrderHandler {
	load := func(_ context.Context, cmd CreateOrderCommand) (*eventsourcing.EventSourcedInstance[orderdomain.OrderID, orderdomain.OrderEvent, orderdomain.Order], error) {
		order := orderdomain.NewOrder(cmd.OrderID).Create(cmd.CustomerID, cmd.Amount)
		fresh := eventsourcing.NewEventSourcedInstance(order, golphin.MinVersion)
		return &fresh, nil
	}
	h := &CreateOrderHandler{
		OrderCommandHandler: newOrderCommandHandler[CreateOrderCommand, any](collect, load, nil, nil),
	}
	h.HandleCommand = func(_ context.Context, _ CreateOrderCommand, _ *eventsourcing.EventSourcedInstance[orderdomain.OrderID, orderdomain.OrderEvent, orderdomain.Order]) (any, error) {
		return nil, nil
	}
	return h
}

// Compile-time interface compliance.
var _ commandbus.Command = CreateOrderCommand{}
