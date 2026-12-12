// Package order is the Protobuf adapter of the Order bounded context for
// commands published over AWS SQS and the S3 secondary event store. It mirrors
// the Avro/Jackson adapter layout: the proto messages are defined in
// order.proto and the domain is projected to/from them here.
package order

import (
	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/commandbus"
	ordercommand "github.com/gustavogitzel/golphin/example/internal/application/command/order"
	orderdomain "github.com/gustavogitzel/golphin/example/internal/domain/order"
	"github.com/gustavogitzel/golphin/serialization/protobuf"
)

// NewProtobufConverterRegistry registers the Protobuf converters for the
// commands published over Protobuf messaging (SQS) and the events persisted in
// the S3 secondary event store.
func NewProtobufConverterRegistry() (*protobuf.ConverterRegistry, error) {
	registry := protobuf.NewConverterRegistry()

	if err := registry.RegisterTyped("pay_order", protobuf.NewConverter[ordercommand.PayOrderCommand, *PayOrderCommand](
		func(c ordercommand.PayOrderCommand) *PayOrderCommand {
			return &PayOrderCommand{
				OrderId:   c.CommandBase.OrderID.String(),
				CommandId: string(c.CommandBase.CommandID),
				CreatedOn: c.CommandBase.CreatedOn,
			}
		},
		func(p *PayOrderCommand) ordercommand.PayOrderCommand {
			return ordercommand.PayOrderCommand{
				CommandBase: ordercommand.CommandBase{
					OrderID:   orderdomain.OrderID(p.OrderId),
					CommandID: commandbus.CommandID(p.CommandId),
					CreatedOn: p.CreatedOn,
				},
			}
		},
	)); err != nil {
		return nil, err
	}

	if err := registry.RegisterTyped("cancel_order", protobuf.NewConverter[ordercommand.CancelOrderCommand, *CancelOrderCommand](
		func(c ordercommand.CancelOrderCommand) *CancelOrderCommand {
			return &CancelOrderCommand{
				OrderId:   c.CommandBase.OrderID.String(),
				CommandId: string(c.CommandBase.CommandID),
				CreatedOn: c.CommandBase.CreatedOn,
			}
		},
		func(p *CancelOrderCommand) ordercommand.CancelOrderCommand {
			return ordercommand.CancelOrderCommand{
				CommandBase: ordercommand.CommandBase{
					OrderID:   orderdomain.OrderID(p.OrderId),
					CommandID: commandbus.CommandID(p.CommandId),
					CreatedOn: p.CreatedOn,
				},
			}
		},
	)); err != nil {
		return nil, err
	}

	if err := registry.RegisterTyped("order_event_stream", protobuf.NewConverter[[]orderdomain.OrderEvent, *OrderEventStream](
		func(events []orderdomain.OrderEvent) *OrderEventStream {
			out := make([]*OrderEvent, len(events))
			for i, e := range events {
				out[i] = eventToProto(e)
			}
			return &OrderEventStream{Events: out}
		},
		func(s *OrderEventStream) []orderdomain.OrderEvent {
			out := make([]orderdomain.OrderEvent, len(s.Events))
			for i, e := range s.Events {
				out[i] = protoToEvent(e)
			}
			return out
		},
	)); err != nil {
		return nil, err
	}

	return registry, nil
}

// eventToProto projects an event into its protobuf oneof representation.
func eventToProto(e orderdomain.OrderEvent) *OrderEvent {
	switch ev := e.(type) {
	case orderdomain.OrderCreated:
		return &OrderEvent{Event: &OrderEvent_OrderCreated{OrderCreated: &OrderCreated{
			OrderId:    ev.OrderID.String(),
			EventId:    string(ev.EventID()),
			OccurredOn: ev.OccurredOn().UnixMilli(),
			CustomerId: ev.CustomerID.String(),
			Amount:     int32(ev.Amount),
			Metadata:   metadataToProto(ev.Metadata()),
		}}}
	case orderdomain.OrderPaid:
		return &OrderEvent{Event: &OrderEvent_OrderPaid{OrderPaid: &OrderPaid{
			OrderId:    ev.OrderID.String(),
			EventId:    string(ev.EventID()),
			OccurredOn: ev.OccurredOn().UnixMilli(),
			CustomerId: ev.CustomerID.String(),
			Metadata:   metadataToProto(ev.Metadata()),
		}}}
	case orderdomain.OrderCancelled:
		return &OrderEvent{Event: &OrderEvent_OrderCancelled{OrderCancelled: &OrderCancelled{
			OrderId:    ev.OrderID.String(),
			EventId:    string(ev.EventID()),
			OccurredOn: ev.OccurredOn().UnixMilli(),
			CustomerId: ev.CustomerID.String(),
			Metadata:   metadataToProto(ev.Metadata()),
		}}}
	default:
		return nil
	}
}

// protoToEvent reconstructs an event from its protobuf oneof representation.
func protoToEvent(e *OrderEvent) orderdomain.OrderEvent {
	switch ev := e.Event.(type) {
	case *OrderEvent_OrderCreated:
		c := ev.OrderCreated
		return orderdomain.OrderCreated{
			OrderEventBase: orderdomain.OrderEventBase{
				OrderID:    orderdomain.OrderID(c.OrderId),
				EventID:    golphin.EventID(c.EventId),
				OccurredOn: c.OccurredOn,
				Metadata:   metadataFromProto(c.Metadata),
			},
			CustomerID: orderdomain.CustomerID(c.CustomerId),
			Amount:     int(c.Amount),
		}
	case *OrderEvent_OrderPaid:
		p := ev.OrderPaid
		return orderdomain.OrderPaid{
			OrderEventBase: orderdomain.OrderEventBase{
				OrderID:    orderdomain.OrderID(p.OrderId),
				EventID:    golphin.EventID(p.EventId),
				OccurredOn: p.OccurredOn,
				Metadata:   metadataFromProto(p.Metadata),
			},
			CustomerID: orderdomain.CustomerID(p.CustomerId),
		}
	case *OrderEvent_OrderCancelled:
		c := ev.OrderCancelled
		return orderdomain.OrderCancelled{
			OrderEventBase: orderdomain.OrderEventBase{
				OrderID:    orderdomain.OrderID(c.OrderId),
				EventID:    golphin.EventID(c.EventId),
				OccurredOn: c.OccurredOn,
				Metadata:   metadataFromProto(c.Metadata),
			},
			CustomerID: orderdomain.CustomerID(c.CustomerId),
		}
	default:
		return nil
	}
}

// metadataToProto normalizes the runtime metadata map for protobuf (protobuf
// map fields reject nil).
func metadataToProto(metadata map[string]string) map[string]string {
	if metadata == nil {
		return map[string]string{}
	}
	return metadata
}

// metadataFromProto restores the metadata map from its protobuf representation.
func metadataFromProto(metadata map[string]string) map[string]string {
	if metadata == nil {
		return map[string]string{}
	}
	return metadata
}
