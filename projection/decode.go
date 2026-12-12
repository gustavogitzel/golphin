package projection

import (
	"context"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventstore"
)

// EventStoreDecoder returns a decode function that turns a raw EventRecord into a
// typed EventStreamVersion: it deserializes the payload through the event store
// and rebuilds the aggregate id from its persisted string form. It is the
// projection counterpart of the relay's EventStreamRelayHandler deserialization,
// lifted into the manager's decode hook so the manager stays decoupled from the
// concrete event store.
func EventStoreDecoder[ID golphin.AggregateID, E golphin.Event](
	store *eventstore.EventStore,
	idFromString func(string) ID,
) func(context.Context, EventRecord) (golphin.EventStreamVersion[ID, E], error) {
	return func(ctx context.Context, rec EventRecord) (golphin.EventStreamVersion[ID, E], error) {
		raw := eventstore.RawEventStreamVersion{
			StreamID: rec.AggregateKey,
			Version:  rec.Version,
			Schema:   rec.SchemaID,
			Data:     rec.Data,
		}
		events, err := eventstore.DeserializeStreamVersion[E](ctx, store, raw)
		if err != nil {
			return golphin.EventStreamVersion[ID, E]{}, err
		}
		return golphin.EventStreamVersion[ID, E]{
			AggregateID: idFromString(rec.AggregateKey.AggregateID),
			Version:     rec.Version,
			Events:      events,
		}, nil
	}
}
