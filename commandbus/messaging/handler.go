package messaging

import (
	"context"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/commandbus"
	"github.com/gustavogitzel/golphin/messaging"
	msgs "github.com/gustavogitzel/golphin/messaging/serialization"
	"github.com/gustavogitzel/golphin/serialization"
)

// MessagingCommandHandler deserializes a command message and handles it. The
// concrete command type is resolved from the Avro converter registry by the
// message's schema type.
type MessagingCommandHandler struct {
	commandHandlerRegistry commandbus.CommandHandlerRegistry
	aggregateRegistry      *golphin.AggregateRegistry
	deserializer           serialization.Deserializer
}

// NewMessagingCommandHandler builds a MessagingCommandHandler that deserializes
// commands from the given deserializer (already wrapped with the configured
// middlewares, e.g. transfer encoding).
func NewMessagingCommandHandler(
	commandHandlerRegistry commandbus.CommandHandlerRegistry,
	aggregateRegistry *golphin.AggregateRegistry,
	deserializer serialization.Deserializer,
) *MessagingCommandHandler {
	return &MessagingCommandHandler{
		commandHandlerRegistry: commandHandlerRegistry,
		aggregateRegistry:      aggregateRegistry,
		deserializer:           deserializer,
	}
}

// Handle deserializes the message into a command and routes it to its handler.
func (h *MessagingCommandHandler) Handle(ctx context.Context, message messaging.Message) error {
	data, err := msgs.RequiredSerializedData(message)
	if err != nil {
		return err
	}

	var command commandbus.Command
	if err := h.deserializer.Deserialize(ctx, data, &command); err != nil {
		return err
	}

	aggregateMetadata, err := h.aggregateRegistry.FindByAggregateID(command.AggregateID())
	if err != nil {
		return err
	}

	dispatchedCommand := commandbus.DispatchedCommand{
		Command:           command,
		DispatchedOn:      message.Timestamp,
		AggregateMetadata: aggregateMetadata,
	}

	_, err = h.commandHandlerRegistry.Handle(ctx, dispatchedCommand.Handled())
	return err
}

// Compile-time interface compliance.
var _ messaging.MessageConsumerHandler = (*MessagingCommandHandler)(nil)
