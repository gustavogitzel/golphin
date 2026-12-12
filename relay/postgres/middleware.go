package postgres

import (
	"context"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventstore"
	"github.com/gustavogitzel/golphin/storage"
)

// NewOutboxAppendMiddleware returns the eventstore middleware that inserts into
// the outbox in the SAME transaction as the append. This is what resolves BUG 1:
// the outbox row only becomes visible after the append's transaction commits, so
// there is no "reserved but uncommitted id" window larger than the append itself.
//
// The AppendFunc already receives the serialized raw stream version (Data and
// Schema), so nothing is re-serialized here — the bytes are copied straight into
// the outbox.
func NewOutboxAppendMiddleware(pool storage.TxBeginner, tableName string) eventstore.AppendMiddleware {
	return func(next eventstore.AppendFunc) eventstore.AppendFunc {
		return func(ctx context.Context, id eventstore.EventStoreID, aggregateID golphin.AggregateID, raw eventstore.RawEventStreamVersion) error {
			return inTxOrJoin(ctx, pool, func(ctx context.Context) error {
				if err := next(ctx, id, aggregateID, raw); err != nil {
					return err
				}
				return insertOutbox(ctx, tableName, raw.StreamID, raw.Version, raw.Data, raw.Schema)
			})
		}
	}
}
