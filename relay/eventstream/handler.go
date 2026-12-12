// Package eventstream wires the relay outbox to the event stream / event buses:
// it deserializes outbox entries back into typed stream versions and dispatches
// them. It is the framework counterpart of the collector the relay replaces.
package eventstream

import (
	"context"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventbus"
	"github.com/gustavogitzel/golphin/eventstore"
	"github.com/gustavogitzel/golphin/relay"
)

// Handler deserializes event outbox entries and dispatches each stream version
// to the event stream bus and each individual event to the event bus — mirroring
// the collector the relay replaces. idFromString rebuilds the aggregate id from
// its persisted string form.
func Handler[ID golphin.AggregateID, E golphin.Event](
	store *eventstore.EventStore,
	streamBus eventbus.EventStreamBus[ID, E],
	eventBus eventbus.EventBus,
	idFromString func(string) ID,
) relay.Handler {
	return relay.HandlerFunc(func(ctx context.Context, batch []relay.OutboxEntry) error {
		for _, entry := range batch {
			raw := eventstore.RawEventStreamVersion{
				StreamID: entry.AggregateKey,
				Version:  entry.Version,
				Schema:   entry.SchemaID,
				Data:     entry.Data,
			}
			events, err := eventstore.DeserializeStreamVersion[E](ctx, store, raw)
			if err != nil {
				return err
			}
			esv := golphin.EventStreamVersion[ID, E]{
				AggregateID: idFromString(entry.AggregateKey.AggregateID),
				Version:     entry.Version,
				Events:      events,
			}
			if err := streamBus.Dispatch(ctx, esv); err != nil {
				return err
			}
			for _, event := range events {
				if err := eventBus.Dispatch(ctx, event); err != nil {
					return err
				}
			}
		}
		return nil
	})
}
