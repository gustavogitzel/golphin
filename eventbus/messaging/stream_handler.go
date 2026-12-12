package messaging

import (
	"context"
	"fmt"
	"strconv"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventbus"
	"github.com/gustavogitzel/golphin/messaging"
	msgs "github.com/gustavogitzel/golphin/messaging/serialization"
	"github.com/gustavogitzel/golphin/serialization"
)

// MessagingEventStreamHandler deserializes an event stream message and routes
// it to the event stream handlers. The stream is deserialized via its
// collection converter, resolved from the Avro converter registry by the slice
// type ([]E).
type MessagingEventStreamHandler[ID golphin.AggregateID, E golphin.Event] struct {
	eventStreamHandlerRegistry eventbus.EventStreamHandlerRegistry[ID, E]
	aggregateRegistry          *golphin.AggregateRegistry
	deserializer               serialization.CollectionDeserializer
}

// NewMessagingEventStreamHandler builds a MessagingEventStreamHandler that
// deserializes event streams from the given collection deserializer (already
// wrapped with the configured middlewares).
func NewMessagingEventStreamHandler[ID golphin.AggregateID, E golphin.Event](
	eventStreamHandlerRegistry eventbus.EventStreamHandlerRegistry[ID, E],
	aggregateRegistry *golphin.AggregateRegistry,
	deserializer serialization.CollectionDeserializer,
) *MessagingEventStreamHandler[ID, E] {
	return &MessagingEventStreamHandler[ID, E]{
		eventStreamHandlerRegistry: eventStreamHandlerRegistry,
		aggregateRegistry:          aggregateRegistry,
		deserializer:               deserializer,
	}
}

// Handle deserializes the message into an event stream version and routes it to
// its handlers.
func (h *MessagingEventStreamHandler[ID, E]) Handle(ctx context.Context, message messaging.Message) error {
	data, err := msgs.RequiredSerializedData(message)
	if err != nil {
		return err
	}

	var events []E
	if err := h.deserializer.DeserializeCollection(ctx, data, &events); err != nil {
		return err
	}
	if len(events) == 0 {
		return fmt.Errorf("event stream cannot be empty")
	}

	version, err := h.requireVersion(message)
	if err != nil {
		return err
	}

	aggregateID := events[0].AggregateID()
	aggregateMetadata, err := h.aggregateRegistry.FindByAggregateID(aggregateID)
	if err != nil {
		return err
	}
	aggregateKey, err := aggregateMetadata.KeyOf(aggregateID)
	if err != nil {
		return err
	}

	id, ok := aggregateID.(ID)
	if !ok {
		return fmt.Errorf("aggregate id %T does not match stream id type", aggregateID)
	}

	eventStreamVersion := golphin.EventStreamVersion[ID, E]{
		AggregateID: id,
		Version:     version,
		Events:      events,
	}

	dispatched := eventbus.DispatchedEventStreamVersion[ID, E]{
		EventStreamVersion: eventStreamVersion,
		DispatchedOn:       message.Timestamp,
		AggregateKey:       aggregateKey,
	}

	return h.eventStreamHandlerRegistry.Handle(ctx, dispatched.Handled())
}

func (h *MessagingEventStreamHandler[ID, E]) requireVersion(message messaging.Message) (golphin.Version, error) {
	header, ok := message.Headers.Get(AggregateVersionHeader)
	if !ok {
		return 0, fmt.Errorf("header %q is required", AggregateVersionHeader)
	}
	v, err := strconv.ParseInt(header.Value, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid header %q value %q: %w", AggregateVersionHeader, header.Value, err)
	}
	return golphin.Version(v), nil
}

// Compile-time interface compliance.
var _ messaging.MessageConsumerHandler = (*MessagingEventStreamHandler[golphin.AggregateID, golphin.Event])(nil)
