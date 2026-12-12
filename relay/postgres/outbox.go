package postgres

import (
	"context"
	"errors"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/storage"
)

// errNoTransaction is returned when the outbox insert is attempted outside a
// transaction — the append/save and the outbox must share one transaction to be
// atomic.
var errNoTransaction = errors.New("relay/postgres: no transaction in context (outbox insert must run inside a transaction)")

// inTxOrJoin runs fn inside the ambient transaction when one is present,
// otherwise opens and commits/rolls back one. The join-vs-begin decision lives
// here so the event and snapshot outbox middlewares share it.
//
// Joining (rather than blindly beginning) is what prevents shadowing: opening a
// new transaction when an outer one exists would hide the outer transaction from
// the repository and break atomicity of the outer unit of work.
func inTxOrJoin(ctx context.Context, pool storage.TxBeginner, fn func(context.Context) error) error {
	if _, ok := storage.TxFromContext(ctx); ok {
		return fn(ctx)
	}
	return storage.InTx(ctx, pool, fn)
}

// insertOutbox inserts one outbox row in the ambient transaction. created_tx is
// set by DEFAULT pg_current_xact_id(), so it equals the surrounding append/save
// transaction's xid — the exact property the relay worker's xmin filter relies
// on.
func insertOutbox(
	ctx context.Context,
	tableName string,
	key golphin.AggregateKey,
	version golphin.Version,
	data []byte,
	schema string,
) error {
	tx, ok := storage.TxFromContext(ctx)
	if !ok {
		return errNoTransaction
	}
	_, err := tx.Exec(ctx,
		`INSERT INTO `+tableName+
			` (aggregate_type, aggregate_id, version, data, schema_id)
		 VALUES ($1,$2,$3,$4,$5)`,
		key.AggregateType,
		key.AggregateID,
		version.ToInt64(),
		data,
		schema,
	)
	return err
}
