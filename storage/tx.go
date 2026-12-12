package storage

import (
	"context"

	"github.com/jackc/pgx/v5"
)

type txKey struct{}

// TxBeginner is the subset of a PostgreSQL datasource needed to open a
// transaction. *pgxpool.Pool.Begin(ctx) → (pgx.Tx, error) satisfies it, as does
// pgx.Tx.Begin (savepoints) and pgxmock.PgxPoolIface.
type TxBeginner interface {
	Begin(ctx context.Context) (pgx.Tx, error)
}

// WithTx injects tx into ctx so repositories can resolve it via TxFromContext.
// This is the transaction propagation primitive used to make the event-store
// append and the relay outbox insert atomic: the outbox middleware opens a TX,
// injects it, and the repository resolves it instead of its fixed pool.
func WithTx(ctx context.Context, tx pgx.Tx) context.Context {
	return context.WithValue(ctx, txKey{}, tx)
}

// TxFromContext returns the transaction stored in ctx, if any. Repositories use
// it to prefer the ambient transaction over their own pool.
func TxFromContext(ctx context.Context) (pgx.Tx, bool) {
	tx, ok := ctx.Value(txKey{}).(pgx.Tx)
	return tx, ok
}

// InTx runs fn inside a transaction: it commits on success and rolls back on
// error or panic. The transaction is available to fn via TxFromContext.
//
// InTx is always-begin (top-level): it does not join an existing ambient
// transaction. The join-vs-begin decision lives in the callers that need it
// (e.g. the relay outbox middleware), where the semantics are explicit.
func InTx(ctx context.Context, b TxBeginner, fn func(context.Context) error) error {
	tx, err := b.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() {
		if p := recover(); p != nil {
			_ = tx.Rollback(ctx)
			panic(p)
		}
	}()
	if err := fn(WithTx(ctx, tx)); err != nil {
		_ = tx.Rollback(ctx)
		return err
	}
	return tx.Commit(ctx)
}
