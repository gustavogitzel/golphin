package messaging

import (
	"context"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventbus"
	"github.com/gustavogitzel/golphin/messaging"
	msgs "github.com/gustavogitzel/golphin/messaging/serialization"
	"github.com/gustavogitzel/golphin/serialization"
)

// MessagingEventStreamDispatcher publishes event stream versions as messages.
// It implements eventbus.EventStreamDispatcher.
type MessagingEventStreamDispatcher[ID golphin.AggregateID, E golphin.Event] struct {
	serializer       serialization.CollectionSerializer
	messagePublisher messaging.MessagePublisher
}

// NewMessagingEventStreamDispatcher builds a MessagingEventStreamDispatcher.
func NewMessagingEventStreamDispatcher[ID golphin.AggregateID, E golphin.Event](serializer serialization.CollectionSerializer, messagePublisher messaging.MessagePublisher) *MessagingEventStreamDispatcher[ID, E] {
	return &MessagingEventStreamDispatcher[ID, E]{serializer: serializer, messagePublisher: messagePublisher}
}

// Dispatch serializes the event stream version's events and publishes it as a
// message.
func (d *MessagingEventStreamDispatcher[ID, E]) Dispatch(ctx context.Context, eventStreamVersion eventbus.DispatchedEventStreamVersion[ID, E]) error {
	key := eventStreamVersion.AggregateKey.String()
	version := eventStreamVersion.EventStreamVersion.Version.String()

	data, err := d.serializer.SerializeCollection(ctx, eventStreamVersion.EventStreamVersion.Events)
	if err != nil {
		return err
	}

	message := msgs.SerializedMessage(
		messaging.NewSimpleMessageReference(
			messaging.MessageID(key+":"+version),
			messaging.MessageKey(key),
		),
		data,
		messaging.NewMessageHeaders(
			messaging.MessageHeader{Name: AggregateIDHeader, Value: key},
			messaging.MessageHeader{Name: AggregateVersionHeader, Value: version},
		),
		d.timestamp(eventStreamVersion.EventStreamVersion.Events),
	)

	return d.messagePublisher.Publish(ctx, message)
}

// timestamp returns the last event's OccurredOn, falling back to now for an
// empty stream.
func (d *MessagingEventStreamDispatcher[ID, E]) timestamp(events []E) time.Time {
	if len(events) == 0 {
		return time.Now()
	}
	return events[len(events)-1].OccurredOn()
}

// Compile-time interface compliance.
var _ eventbus.EventStreamDispatcher[golphin.AggregateID, golphin.Event] = (*MessagingEventStreamDispatcher[golphin.AggregateID, golphin.Event])(nil)
