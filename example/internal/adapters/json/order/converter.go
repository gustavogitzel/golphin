// Package order is the Jackson (JSON) adapter of the Order bounded context for
// commands published over AWS SQS and the S3 secondary event store. It mirrors
// the Avro adapter layout: the JSON shape is defined here (schema structs) and
// projected to/from the domain types, so no `json` tags leak into the domain.
package order

import (
	"reflect"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/commandbus"
	ordercommand "github.com/gustavogitzel/golphin/example/internal/application/command/order"
	orderdomain "github.com/gustavogitzel/golphin/example/internal/domain/order"
	"github.com/gustavogitzel/golphin/serialization/json"
)

// payOrderCommandSchema is the JSON representation of PayOrderCommand.
type payOrderCommandSchema struct {
	OrderID   string `json:"orderId"`
	CommandID string `json:"commandId"`
	CreatedOn int64  `json:"createdOn"`
}

// NewJsonConverterRegistry registers the Jackson converters for the commands
// published over JSON messaging (SQS) and the events persisted in the S3
// secondary event store.
func NewJsonConverterRegistry() (*json.ConverterRegistry, error) {
	registry := json.NewConverterRegistry()

	if err := registry.RegisterTyped("pay_order", json.NewConverter[ordercommand.PayOrderCommand, payOrderCommandSchema](
		func(c ordercommand.PayOrderCommand) payOrderCommandSchema {
			return payOrderCommandSchema{
				OrderID:   c.OrderID.String(),
				CommandID: string(c.CommandID()),
				CreatedOn: c.CreatedOn().UnixMilli(),
			}
		},
		func(s payOrderCommandSchema) ordercommand.PayOrderCommand {
			return ordercommand.PayOrderCommand{
				CommandBase: ordercommand.CommandBase{
					OrderID:   orderdomain.OrderID(s.OrderID),
					CommandID: commandbus.CommandID(s.CommandID),
					CreatedOn: s.CreatedOn,
				},
			}
		},
	)); err != nil {
		return nil, err
	}

	if err := registry.RegisterTyped("order_event_stream", json.NewConverter[[]orderdomain.OrderEvent, []any](
		func(events []orderdomain.OrderEvent) []any {
			out := make([]any, len(events))
			for i, e := range events {
				out[i] = eventToJSONMap(e)
			}
			return out
		},
		func(values []any) []orderdomain.OrderEvent {
			out := make([]orderdomain.OrderEvent, len(values))
			for i, v := range values {
				out[i] = jsonToEvent(v.(map[string]any))
			}
			return out
		},
	)); err != nil {
		return nil, err
	}

	return registry, nil
}

// eventToJSONMap projects an event into its JSON representation, discriminated
// by a `type` field (mirrors the Avro event-stream union map).
func eventToJSONMap(e orderdomain.OrderEvent) map[string]any {
	switch ev := e.(type) {
	case orderdomain.OrderCreated:
		return map[string]any{
			"type":       reflect.TypeOf(ev).String(),
			"orderId":    ev.OrderID.String(),
			"eventId":    string(ev.EventID()),
			"occurredOn": ev.OccurredOn().UnixMilli(),
			"customerId": ev.CustomerID.String(),
			"amount":     ev.Amount,
			"metadata":   metadataToJSON(ev.Metadata()),
		}
	case orderdomain.OrderPaid:
		return map[string]any{
			"type":       reflect.TypeOf(ev).String(),
			"orderId":    ev.OrderID.String(),
			"eventId":    string(ev.EventID()),
			"occurredOn": ev.OccurredOn().UnixMilli(),
			"customerId": ev.CustomerID.String(),
			"metadata":   metadataToJSON(ev.Metadata()),
		}
	default:
		return nil
	}
}

// jsonToEvent reconstructs an event from its JSON representation, using the
// `type` discriminator to pick the concrete variant.
func jsonToEvent(m map[string]any) orderdomain.OrderEvent {
	base := orderdomain.OrderEventBase{
		OrderID:    orderdomain.OrderID(m["orderId"].(string)),
		EventID:    golphin.EventID(m["eventId"].(string)),
		OccurredOn: int64(m["occurredOn"].(float64)),
		Metadata:   metadataFromJSON(m["metadata"]),
	}
	switch m["type"] {
	case reflect.TypeOf(orderdomain.OrderPaid{}).String():
		return orderdomain.OrderPaid{
			OrderEventBase: base,
			CustomerID:     orderdomain.CustomerID(m["customerId"].(string)),
		}
	default: // order.OrderCreated
		return orderdomain.OrderCreated{
			OrderEventBase: base,
			CustomerID:     orderdomain.CustomerID(m["customerId"].(string)),
			Amount:         int(m["amount"].(float64)),
		}
	}
}

// metadataToJSON normalizes the runtime metadata map for JSON serialization
// (a nil map marshals as null; we normalize to an empty object).
func metadataToJSON(metadata map[string]string) map[string]string {
	if metadata == nil {
		return map[string]string{}
	}
	return metadata
}

// metadataFromJSON restores the metadata map from its JSON representation,
// which decodes as map[string]any when targeting any.
func metadataFromJSON(v any) map[string]string {
	out := map[string]string{}
	switch m := v.(type) {
	case map[string]string:
		for k, val := range m {
			out[k] = val
		}
	case map[string]any:
		for k, val := range m {
			if s, ok := val.(string); ok {
				out[k] = s
			}
		}
	}
	return out
}
