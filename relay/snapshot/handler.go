// Package snapshot wires the relay outbox to the snapshot bus: it deserializes
// outbox entries back into typed aggregate snapshots and dispatches them.
package snapshot

import (
	"context"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/relay"
	"github.com/gustavogitzel/golphin/snapshotbus"
	"github.com/gustavogitzel/golphin/snapshotstore"
)

// Handler deserializes snapshot outbox entries and dispatches each snapshot to
// the snapshot bus.
func Handler[ID golphin.AggregateID, A golphin.AggregateRoot[ID]](
	store *snapshotstore.SnapshotStore,
	bus snapshotbus.SnapshotBus[ID, A],
) relay.Handler {
	return relay.HandlerFunc(func(ctx context.Context, batch []relay.OutboxEntry) error {
		for _, entry := range batch {
			raw := snapshotstore.RawAggregateSnapshot{
				SnapshotID: entry.AggregateKey,
				Version:    entry.Version,
				Schema:     entry.SchemaID,
				Data:       entry.Data,
				TakenOn:    entry.CreatedAt,
			}
			root, err := snapshotstore.DeserializeSnapshot[ID, A](ctx, store, raw)
			if err != nil {
				return err
			}
			if err := bus.Dispatch(ctx, golphin.AggregateSnapshot[ID, A]{
				Root:    root,
				Version: entry.Version,
				TakenOn: entry.CreatedAt,
			}); err != nil {
				return err
			}
		}
		return nil
	})
}
