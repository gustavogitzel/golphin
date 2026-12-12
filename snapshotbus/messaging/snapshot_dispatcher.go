package messaging

import (
	"context"
	"strconv"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/messaging"
	msgs "github.com/gustavogitzel/golphin/messaging/serialization"
	"github.com/gustavogitzel/golphin/serialization"
	"github.com/gustavogitzel/golphin/snapshotbus"
)

// MessagingSnapshotDispatcher publishes snapshots as messages. It implements
// snapshotbus.SnapshotDispatcher.
type MessagingSnapshotDispatcher[ID golphin.AggregateID, A golphin.AggregateRoot[ID]] struct {
	serializer       serialization.Serializer
	messagePublisher messaging.MessagePublisher
}

// NewMessagingSnapshotDispatcher builds a MessagingSnapshotDispatcher.
func NewMessagingSnapshotDispatcher[ID golphin.AggregateID, A golphin.AggregateRoot[ID]](serializer serialization.Serializer, messagePublisher messaging.MessagePublisher) *MessagingSnapshotDispatcher[ID, A] {
	return &MessagingSnapshotDispatcher[ID, A]{serializer: serializer, messagePublisher: messagePublisher}
}

// Dispatch serializes the snapshot and publishes it as a message.
func (d *MessagingSnapshotDispatcher[ID, A]) Dispatch(ctx context.Context, snapshot snapshotbus.DispatchedSnapshot[ID, A]) error {
	key := snapshot.AggregateKey.String()
	version := snapshot.Snapshot.Version.String()
	takenOn := strconv.FormatInt(snapshot.Snapshot.TakenOn.UnixMilli(), 10)

	data, err := d.serializer.Serialize(ctx, snapshot.Snapshot.Root)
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
			messaging.MessageHeader{Name: TakenOnHeader, Value: takenOn},
		),
		time.Now(),
	)

	return d.messagePublisher.Publish(ctx, message)
}

// Compile-time interface compliance.
var _ snapshotbus.SnapshotDispatcher[golphin.AggregateID, golphin.AggregateRoot[golphin.AggregateID]] = (*MessagingSnapshotDispatcher[golphin.AggregateID, golphin.AggregateRoot[golphin.AggregateID]])(nil)
