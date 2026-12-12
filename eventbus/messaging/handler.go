package messaging

import (
	"context"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventbus"
	"github.com/gustavogitzel/golphin/messaging"
	msgs "github.com/gustavogitzel/golphin/messaging/serialization"
	"github.com/gustavogitzel/golphin/serialization"
)

// MessagingEventHandler deserializes an event message and handles it. The
// concrete event type is resolved from the Avro converter registry by the
// message's schema type (polymorphic domain events).
type MessagingEventHandler struct {
	eventHandlerRegistry eventbus.EventHandlerRegistry
	aggregateRegistry    *golphin.AggregateRegistry
	deserializer         serialization.Deserializer
}

// NewMessagingEventHandler builds a MessagingEventHandler that deserializes
// events from the given deserializer provider.
func NewMessagingEventHandler(
	eventHandlerRegistry eventbus.EventHandlerRegistry,
	aggregateRegistry *golphin.AggregateRegistry,
	deserializer serialization.Deserializer,
) *MessagingEventHandler {
	return &MessagingEventHandler{
		eventHandlerRegistry: eventHandlerRegistry,
		aggregateRegistry:    aggregateRegistry,
		deserializer:         deserializer,
	}
}

// Handle deserializes the message into an event and routes it to its handlers.
func (h *MessagingEventHandler) Handle(ctx context.Context, message messaging.Message) error {
	data, err := msgs.RequiredSerializedData(message)
	if err != nil {
		return err
	}

	var event golphin.Event
	if err := h.deserializer.Deserialize(ctx, data, &event); err != nil {
		return err
	}

	aggregateMetadata, err := h.aggregateRegistry.FindByAggregateID(event.AggregateID())
	if err != nil {
		return err
	}
	aggregateKey, err := aggregateMetadata.KeyOf(event.AggregateID())
	if err != nil {
		return err
	}

	dispatchedEvent := eventbus.DispatchedEvent{
		Event:        event,
		DispatchedOn: message.Timestamp,
		AggregateKey: aggregateKey,
	}

	return h.eventHandlerRegistry.Handle(ctx, dispatchedEvent.Handled())
}

// Compile-time interface compliance.
var _ messaging.MessageConsumerHandler = (*MessagingEventHandler)(nil)
