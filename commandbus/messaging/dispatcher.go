// Package messaging bridges the command bus with the messaging core: commands
// are published as messages and consumed back into handled commands.
package messaging

import (
	"context"
	"fmt"

	"github.com/gustavogitzel/golphin/commandbus"
	"github.com/gustavogitzel/golphin/messaging"
	msgs "github.com/gustavogitzel/golphin/messaging/serialization"
	"github.com/gustavogitzel/golphin/serialization"
)

// AggregateIDHeader is the message header carrying the aggregate key of a
// command.
const AggregateIDHeader = "X-Golphin-Aggregate-Id"

// MessagingCommandDispatcher publishes commands as messages. It implements
// commandbus.CommandDispatcher.
type MessagingCommandDispatcher struct {
	serializer       serialization.Serializer
	messagePublisher messaging.MessagePublisher
}

// NewMessagingCommandDispatcher builds a MessagingCommandDispatcher.
func NewMessagingCommandDispatcher(serializer serialization.Serializer, messagePublisher messaging.MessagePublisher) *MessagingCommandDispatcher {
	return &MessagingCommandDispatcher{serializer: serializer, messagePublisher: messagePublisher}
}

// Dispatch serializes the command and publishes it as a message.
func (d *MessagingCommandDispatcher) Dispatch(ctx context.Context, command commandbus.DispatchedCommand) error {
	aggregateKey, err := command.AggregateMetadata.KeyOf(command.Command.AggregateID())
	if err != nil {
		return err
	}
	key := aggregateKey.String()

	data, err := d.serializer.Serialize(ctx, command.Command)
	if err != nil {
		return err
	}

	message := msgs.SerializedMessage(
		messaging.NewSimpleMessageReference(
			messaging.MessageID(command.Command.CommandID()),
			messaging.MessageKey(key),
		),
		data,
		messaging.NewMessageHeaders(messaging.MessageHeader{Name: AggregateIDHeader, Value: key}),
		command.Command.CreatedOn(),
	)

	return d.messagePublisher.Publish(ctx, message)
}

// DispatchAndReturn is not supported by this dispatcher.
func (d *MessagingCommandDispatcher) DispatchAndReturn(context.Context, commandbus.DispatchedCommand) (any, error) {
	return nil, fmt.Errorf(
		"this command dispatcher implementation does not support 'dispatchAndReturn' operation. " +
			"Try using the 'dispatch' operation instead or choose another implementation",
	)
}

// Compile-time interface compliance.
var _ commandbus.CommandDispatcher = (*MessagingCommandDispatcher)(nil)
