package order

import (
	golphin "github.com/gustavogitzel/golphin"
	ordercommand "github.com/gustavogitzel/golphin/example/internal/application/command/order"
	orderdomain "github.com/gustavogitzel/golphin/example/internal/domain/order"
	"github.com/gustavogitzel/golphin/serialization"
	"github.com/gustavogitzel/golphin/serialization/avro"
)

// NewAvroConverterRegistry registers the domain converters. Each concrete event
// has its own schema; the event stream unions them (backward_transitive). The
// event schemas are registered before the event stream so hamba/avro can resolve
// the union branches by name.
func NewAvroConverterRegistry() (*avro.ConverterRegistry, error) {
	created, err := schemaVersionRegistry(OrderCreatedSchema, serialization.FullTransitive)
	if err != nil {
		return nil, err
	}
	paid, err := schemaVersionRegistry(OrderPaidSchema, serialization.FullTransitive)
	if err != nil {
		return nil, err
	}
	cancelled, err := schemaVersionRegistry(OrderCancelledSchema, serialization.FullTransitive)
	if err != nil {
		return nil, err
	}
	eventStream, err := schemaVersionRegistry(OrderEventStreamSchema, serialization.BackwardTransitive)
	if err != nil {
		return nil, err
	}
	orderSnapshot, err := schemaVersionRegistry(OrderSchema, serialization.FullTransitive)
	if err != nil {
		return nil, err
	}
	createCommand, err := schemaVersionRegistry(CreateOrderCommandSchema, serialization.FullTransitive)
	if err != nil {
		return nil, err
	}
	payCommand, err := schemaVersionRegistry(PayOrderCommandSchema, serialization.FullTransitive)
	if err != nil {
		return nil, err
	}

	registry := avro.NewConverterRegistry()

	if err := registry.Register(avro.NewIdentityConverter[orderdomain.OrderCreated](created)); err != nil {
		return nil, err
	}
	if err := registry.Register(avro.NewIdentityConverter[orderdomain.OrderPaid](paid)); err != nil {
		return nil, err
	}
	if err := registry.Register(avro.NewIdentityConverter[orderdomain.OrderCancelled](cancelled)); err != nil {
		return nil, err
	}
	if err := registry.Register(newEventStreamConverter(eventStream)); err != nil {
		return nil, err
	}
	if err := registry.Register(avro.NewIdentityConverter[orderdomain.Order](orderSnapshot)); err != nil {
		return nil, err
	}
	if err := registry.Register(avro.NewIdentityConverter[ordercommand.CreateOrderCommand](createCommand)); err != nil {
		return nil, err
	}
	if err := registry.Register(avro.NewIdentityConverter[ordercommand.PayOrderCommand](payCommand)); err != nil {
		return nil, err
	}
	return registry, nil
}

// newEventStreamConverter builds the polymorphic converter for the event stream
// ([]OrderEvent). Each event is projected into a single-entry union map
// ({"OrderCreated": {...}}), which is how hamba/avro encodes a record union.
func newEventStreamConverter(registry *avro.SchemaVersionRegistry) avro.Converter[[]orderdomain.OrderEvent, []any] {
	return avro.NewConverter[[]orderdomain.OrderEvent, []any](
		func(events []orderdomain.OrderEvent) []any {
			out := make([]any, len(events))
			for i, e := range events {
				out[i] = eventToUnionMap(e)
			}
			return out
		},
		func(values []any) []orderdomain.OrderEvent {
			out := make([]orderdomain.OrderEvent, len(values))
			for i, v := range values {
				out[i] = unionMapToEvent(v.(map[string]any))
			}
			return out
		},
		registry,
	)
}

func eventToUnionMap(e orderdomain.OrderEvent) map[string]any {
	switch ev := e.(type) {
	case orderdomain.OrderCreated:
		return map[string]any{"OrderCreated": map[string]any{
			"orderId":    ev.OrderID.String(),
			"eventId":    string(ev.EventID()),
			"occurredOn": ev.OccurredOn().UnixMilli(),
			"customerId": ev.CustomerID.String(),
			"amount":     ev.Amount,
			"metadata":   avro.NormalizeMetadata(ev.Metadata()),
		}}
	case orderdomain.OrderPaid:
		return map[string]any{"OrderPaid": map[string]any{
			"orderId":    ev.OrderID.String(),
			"eventId":    string(ev.EventID()),
			"occurredOn": ev.OccurredOn().UnixMilli(),
			"customerId": ev.CustomerID.String(),
			"metadata":   avro.NormalizeMetadata(ev.Metadata()),
		}}
	case orderdomain.OrderCancelled:
		return map[string]any{"OrderCancelled": map[string]any{
			"orderId":    ev.OrderID.String(),
			"eventId":    string(ev.EventID()),
			"occurredOn": ev.OccurredOn().UnixMilli(),
			"customerId": ev.CustomerID.String(),
			"metadata":   avro.NormalizeMetadata(ev.Metadata()),
		}}
	default:
		return nil
	}
}

func unionMapToEvent(m map[string]any) orderdomain.OrderEvent {
	if created, ok := m["OrderCreated"]; ok {
		fields := created.(map[string]any)
		return orderdomain.OrderCreated{
			OrderEventBase: orderdomain.OrderEventBase{
				OrderID:    orderdomain.OrderID(fields["orderId"].(string)),
				EventID:    golphin.EventID(fields["eventId"].(string)),
				OccurredOn: fields["occurredOn"].(int64),
				Metadata:   avro.MetadataFromValue(fields["metadata"]),
			},
			CustomerID: orderdomain.CustomerID(fields["customerId"].(string)),
			Amount:     fields["amount"].(int),
		}
	}
	if paid, ok := m["OrderPaid"]; ok {
		fields := paid.(map[string]any)
		return orderdomain.OrderPaid{
			OrderEventBase: orderdomain.OrderEventBase{
				OrderID:    orderdomain.OrderID(fields["orderId"].(string)),
				EventID:    golphin.EventID(fields["eventId"].(string)),
				OccurredOn: fields["occurredOn"].(int64),
				Metadata:   avro.MetadataFromValue(fields["metadata"]),
			},
			CustomerID: orderdomain.CustomerID(fields["customerId"].(string)),
		}
	}
	fields := m["OrderCancelled"].(map[string]any)
	return orderdomain.OrderCancelled{
		OrderEventBase: orderdomain.OrderEventBase{
			OrderID:    orderdomain.OrderID(fields["orderId"].(string)),
			EventID:    golphin.EventID(fields["eventId"].(string)),
			OccurredOn: fields["occurredOn"].(int64),
			Metadata:   avro.MetadataFromValue(fields["metadata"]),
		},
		CustomerID: orderdomain.CustomerID(fields["customerId"].(string)),
	}
}

// schemaVersionRegistry builds a single-version schema registry with the given
// compatibility mode.
func schemaVersionRegistry(definition string, mode serialization.SchemaCompatibilityMode) (*avro.SchemaVersionRegistry, error) {
	return avro.NewSchemaVersionRegistry(
		"1",
		mode,
		map[serialization.SchemaVersion]string{"1": definition},
	)
}
