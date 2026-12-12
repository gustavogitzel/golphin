// Package messaging bridges the event bus with the messaging core: events are
// published as messages and consumed back into handled events.
package messaging

import (
	"context"

	"github.com/gustavogitzel/golphin/eventbus"
	"github.com/gustavogitzel/golphin/messaging"
	msgs "github.com/gustavogitzel/golphin/messaging/serialization"
	"github.com/gustavogitzel/golphin/serialization"
)

// MessagingEventDispatcher publishes events as messages. It implements
// eventbus.EventDispatcher.
type MessagingEventDispatcher struct {
	serializer       serialization.Serializer
	messagePublisher messaging.MessagePublisher
}

// NewMessagingEventDispatcher builds a MessagingEventDispatcher.
func NewMessagingEventDispatcher(serializer serialization.Serializer, messagePublisher messaging.MessagePublisher) *MessagingEventDispatcher {
	return &MessagingEventDispatcher{serializer: serializer, messagePublisher: messagePublisher}
}

// Dispatch serializes the event and publishes it as a message.
func (d *MessagingEventDispatcher) Dispatch(ctx context.Context, event eventbus.DispatchedEvent) error {
	key := event.AggregateKey.String()

	data, err := d.serializer.Serialize(ctx, event.Event)
	if err != nil {
		return err
	}

	message := msgs.SerializedMessage(
		messaging.NewSimpleMessageReference(
			messaging.MessageID(event.Event.EventID()),
			messaging.MessageKey(key),
		),
		data,
		messaging.NewMessageHeaders(messaging.MessageHeader{Name: AggregateIDHeader, Value: key}),
		event.Event.OccurredOn(),
	)

	return d.messagePublisher.Publish(ctx, message)
}

// Compile-time interface compliance.
var _ eventbus.EventDispatcher = (*MessagingEventDispatcher)(nil)
