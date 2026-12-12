package messaging

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/messaging"
	msgs "github.com/gustavogitzel/golphin/messaging/serialization"
	"github.com/gustavogitzel/golphin/serialization"
	"github.com/gustavogitzel/golphin/snapshotbus"
)

// MessagingSnapshotHandler deserializes a snapshot message and handles it. The
// snapshot aggregate root is resolved from the Avro converter registry by its
// type.
type MessagingSnapshotHandler[ID golphin.AggregateID, A golphin.AggregateRoot[ID]] struct {
	snapshotHandlerRegistry snapshotbus.SnapshotHandlerRegistry[ID, A]
	aggregateRegistry       *golphin.AggregateRegistry
	deserializer            serialization.Deserializer
}

// NewMessagingSnapshotHandler builds a MessagingSnapshotHandler that
// deserializes snapshots from the given deserializer provider.
func NewMessagingSnapshotHandler[ID golphin.AggregateID, A golphin.AggregateRoot[ID]](
	snapshotHandlerRegistry snapshotbus.SnapshotHandlerRegistry[ID, A],
	aggregateRegistry *golphin.AggregateRegistry,
	deserializer serialization.Deserializer,
) *MessagingSnapshotHandler[ID, A] {
	return &MessagingSnapshotHandler[ID, A]{
		snapshotHandlerRegistry: snapshotHandlerRegistry,
		aggregateRegistry:       aggregateRegistry,
		deserializer:            deserializer,
	}
}

// Handle deserializes the message into a snapshot and routes it to its handlers.
func (h *MessagingSnapshotHandler[ID, A]) Handle(ctx context.Context, message messaging.Message) error {
	data, err := msgs.RequiredSerializedData(message)
	if err != nil {
		return err
	}

	version, err := h.requireVersion(message)
	if err != nil {
		return err
	}

	var root A
	if err := h.deserializer.Deserialize(ctx, data, &root); err != nil {
		return err
	}

	snapshot := golphin.AggregateSnapshot[ID, A]{Root: root, Version: version, TakenOn: h.takenOn(message)}

	aggregateKey, err := h.aggregateKey(message, root.ID())
	if err != nil {
		return err
	}

	dispatched := snapshotbus.DispatchedSnapshot[ID, A]{
		Snapshot:     snapshot,
		DispatchedOn: message.Timestamp,
		AggregateKey: aggregateKey,
	}

	return h.snapshotHandlerRegistry.Handle(ctx, dispatched.Handled())
}

func (h *MessagingSnapshotHandler[ID, A]) aggregateKey(message messaging.Message, id ID) (golphin.AggregateKey, error) {
	if metadata := h.aggregateRegistry.FindByAggregateIDOrNil(id); metadata != nil {
		return metadata.KeyOf(id)
	}
	return externalKey(message, id), nil
}

func (h *MessagingSnapshotHandler[ID, A]) requireVersion(message messaging.Message) (golphin.Version, error) {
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

func (h *MessagingSnapshotHandler[ID, A]) takenOn(message messaging.Message) time.Time {
	header, ok := message.Headers.Get(TakenOnHeader)
	if !ok {
		return time.Now()
	}
	millis, err := strconv.ParseInt(header.Value, 10, 64)
	if err != nil {
		return time.Now()
	}
	return time.UnixMilli(millis)
}

// externalKey builds the aggregate key for a snapshot whose aggregate is not
// registered locally, prefixing the aggregate type with "external".
func externalKey(message messaging.Message, id golphin.AggregateID) golphin.AggregateKey {
	aggregateType := "external"
	if key, ok := aggregateKeyFromMessage(message); ok {
		aggregateType = "external_" + key.AggregateType
	}
	return golphin.AggregateKey{AggregateType: aggregateType, AggregateID: id.String()}
}

// aggregateKeyFromMessage parses the aggregate key from the aggregate id header,
// falling back to the message reference key.
func aggregateKeyFromMessage(message messaging.Message) (golphin.AggregateKey, bool) {
	if header, ok := message.Headers.Get(AggregateIDHeader); ok {
		if key, err := golphin.ParseAggregateKey(header.Value); err == nil {
			return key, true
		}
	}
	if key, err := golphin.ParseAggregateKey(message.Ref.Key().String()); err == nil {
		return key, true
	}
	return golphin.AggregateKey{}, false
}

// Compile-time interface compliance.
var _ messaging.MessageConsumerHandler = (*MessagingSnapshotHandler[golphin.AggregateID, golphin.AggregateRoot[golphin.AggregateID]])(nil)
