// Package postgres provides a PostgreSQL-backed projection.CheckpointStore.
package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/gustavogitzel/golphin/projection"
	"github.com/gustavogitzel/golphin/storage"
	"github.com/jackc/pgx/v5"
)

// Store is a PostgreSQL checkpoint store implementing
// projection.CheckpointStore.
//
// It is transaction-aware: Get/Set resolve the ambient transaction via
// storage.TxFromContext (so a checkpoint commit shares the transaction with the
// read-model write), and fall back to the pool otherwise.
type Store struct {
	db        storage.Querier
	tableName string
}

// NewStore builds a checkpoint store against the given datasource and table. The
// table name is a trusted identifier set at configuration time.
func NewStore(db storage.Querier, tableName string) *Store {
	return &Store{db: db, tableName: tableName}
}

// q resolves the querier: it prefers the ambient transaction injected via
// storage.WithTx, falling back to the pool otherwise.
func (s *Store) q(ctx context.Context) storage.Querier {
	if tx, ok := storage.TxFromContext(ctx); ok {
		return tx
	}
	return s.db
}

// Get implements projection.CheckpointStore. It returns the zero-value
// Checkpoint (LastGlobalID == 0) for an unknown subscription — not an error.
func (s *Store) Get(ctx context.Context, name projection.SubscriptionName) (projection.Checkpoint, error) {
	var (
		lastGlobalID int64
		updatedAt    time.Time
	)
	err := s.q(ctx).QueryRow(ctx,
		`SELECT last_global_id, updated_at FROM `+s.tableName+` WHERE subscription_name = $1`,
		string(name),
	).Scan(&lastGlobalID, &updatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return projection.Checkpoint{}, nil
	}
	if err != nil {
		return projection.Checkpoint{}, err
	}
	return projection.Checkpoint{LastGlobalID: lastGlobalID, UpdatedAt: updatedAt}, nil
}

// Set implements projection.CheckpointStore. It upserts the checkpoint; the
// caller (the projection manager) is responsible for setting UpdatedAt.
func (s *Store) Set(ctx context.Context, name projection.SubscriptionName, cp projection.Checkpoint) error {
	_, err := s.q(ctx).Exec(ctx,
		`INSERT INTO `+s.tableName+` (subscription_name, last_global_id, updated_at)
		 VALUES ($1, $2, $3)
		 ON CONFLICT (subscription_name) DO UPDATE SET
		   last_global_id = EXCLUDED.last_global_id,
		   updated_at = EXCLUDED.updated_at`,
		string(name),
		cp.LastGlobalID,
		cp.UpdatedAt,
	)
	return err
}

// Compile-time interface compliance.
var _ projection.CheckpointStore = (*Store)(nil)
