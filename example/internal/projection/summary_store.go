// Package projection is the Order read-model projection: it folds the global
// ordered event store into the order_summary table (queryable by customer),
// checkpointing progress and supporting replay-from-zero.
package projection

import (
	"context"
	"errors"

	"github.com/gustavogitzel/golphin/storage"
	"github.com/jackc/pgx/v5"
)

// Summary is one order_summary row (the read model).
type Summary struct {
	AggregateID string `json:"aggregateId"`
	CustomerID  string `json:"customerId"`
	Amount      int    `json:"amount"`
	Status      string `json:"status"`
	LastVersion int64  `json:"lastVersion"`
}

// SummaryStore persists and reads the order_summary read model. Writes resolve
// the ambient transaction (storage.WithTx), so a projection's read-model write
// commits atomically with its checkpoint.
type SummaryStore struct {
	db storage.Querier
}

// NewSummaryStore builds a SummaryStore against the given datasource.
func NewSummaryStore(db storage.Querier) *SummaryStore {
	return &SummaryStore{db: db}
}

// q resolves the querier: prefer the ambient transaction, fall back to the pool.
func (s *SummaryStore) q(ctx context.Context) storage.Querier {
	if tx, ok := storage.TxFromContext(ctx); ok {
		return tx
	}
	return s.db
}

// Upsert writes the summary with a last_version guard: the row only changes when
// the incoming version is strictly newer than the stored one. This is the
// idempotency pattern (§2.5) that makes at-least-once and replay safe.
func (s *SummaryStore) Upsert(ctx context.Context, summary Summary) error {
	_, err := s.q(ctx).Exec(ctx, `
		INSERT INTO order_summary (aggregate_id, customer_id, amount, status, last_version)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (aggregate_id) DO UPDATE SET
			customer_id  = EXCLUDED.customer_id,
			amount       = EXCLUDED.amount,
			status       = EXCLUDED.status,
			last_version = EXCLUDED.last_version
		WHERE order_summary.last_version < EXCLUDED.last_version`,
		summary.AggregateID,
		summary.CustomerID,
		summary.Amount,
		summary.Status,
		summary.LastVersion,
	)
	return err
}

// FindByCustomerID returns the summaries of a customer, in aggregate-id order.
func (s *SummaryStore) FindByCustomerID(ctx context.Context, customerID string) ([]Summary, error) {
	rows, err := s.q(ctx).Query(ctx, `
		SELECT aggregate_id, customer_id, amount, status, last_version
		FROM order_summary
		WHERE customer_id = $1
		ORDER BY aggregate_id`, customerID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]Summary, 0)
	for rows.Next() {
		var sm Summary
		if err := rows.Scan(&sm.AggregateID, &sm.CustomerID, &sm.Amount, &sm.Status, &sm.LastVersion); err != nil {
			return nil, err
		}
		out = append(out, sm)
	}
	return out, rows.Err()
}

// FindByAggregateID returns the summary of one order, or the zero-value Summary
// when it has not been projected yet.
func (s *SummaryStore) FindByAggregateID(ctx context.Context, aggregateID string) (Summary, error) {
	var sm Summary
	err := s.q(ctx).QueryRow(ctx, `
		SELECT aggregate_id, customer_id, amount, status, last_version
		FROM order_summary
		WHERE aggregate_id = $1`, aggregateID).
		Scan(&sm.AggregateID, &sm.CustomerID, &sm.Amount, &sm.Status, &sm.LastVersion)
	if errors.Is(err, pgx.ErrNoRows) {
		return Summary{}, nil
	}
	return sm, err
}

// Reset clears the read model — the domain reset callback used by replay.
func (s *SummaryStore) Reset(ctx context.Context) error {
	_, err := s.q(ctx).Exec(ctx, `DELETE FROM order_summary`)
	return err
}
