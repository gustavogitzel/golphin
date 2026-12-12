package postgres

import (
	"context"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/snapshotstore"
	"github.com/gustavogitzel/golphin/storage"
)

// NewSnapshotOutboxAppendMiddleware returns the snapshotstore middleware that
// inserts into the snapshot outbox in the SAME transaction as the save. It is
// the snapshot-relay analogue of NewOutboxAppendMiddleware: same BUG 1 fix
// (snapshot-xmin visibility), same join-vs-begin semantics.
//
// The SaveFunc already receives the serialized raw snapshot (Data and Schema),
// so nothing is re-serialized here.
func NewSnapshotOutboxAppendMiddleware(pool storage.TxBeginner, tableName string) snapshotstore.SaveMiddleware {
	return func(next snapshotstore.SaveFunc) snapshotstore.SaveFunc {
		return func(ctx context.Context, id snapshotstore.SnapshotStoreID, aggregateID golphin.AggregateID, raw snapshotstore.RawAggregateSnapshot) error {
			return inTxOrJoin(ctx, pool, func(ctx context.Context) error {
				if err := next(ctx, id, aggregateID, raw); err != nil {
					return err
				}
				return insertOutbox(ctx, tableName, raw.SnapshotID, raw.Version, raw.Data, raw.Schema)
			})
		}
	}
}
