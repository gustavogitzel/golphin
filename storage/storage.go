// Package storage defines the datasource contract shared by the bootstrap
// (app) and the store autoconfigurations. It is the single place where the
// concrete PostgreSQL pool (pgxpool) lives, so app/autoconfigure depend on an
// interface instead of a concrete datasource type.
// The PostgreSQL backend consumes a shared pool (provisioned here), while the
// AWS backends build stateless HTTP clients and Scylla builds a gocql session
// from their per-store config. All owned datasources are registered in a
// Datasources aggregate and released uniformly by Components.Close.
package storage

import (
	"context"
	"fmt"

	"github.com/gustavogitzel/golphin/datadog"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Querier is the subset of pgx operations the repositories need. It is
// satisfied by *pgxpool.Pool and pgx.Tx.
type Querier interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// Pool is a Querier datasource whose lifecycle the application owns. It is
// satisfied by *pgxpool.Pool. It also opens transactions (TxBeginner) so the
// relay outbox middleware can write the outbox in the same transaction as the
// store append/save.
type Pool interface {
	Querier
	TxBeginner
	// Ping checks the database health.
	Ping(ctx context.Context) error
	Close()
}

// NewPool builds and validates a PostgreSQL pool from the given DSN. It pings
// the pool before returning so the application fails fast on a bad datasource.
func NewPool(ctx context.Context, url string) (Pool, error) {
	if url == "" {
		return nil, fmt.Errorf("storage: postgres url is required")
	}
	pool, err := datadog.NewPool(ctx, url)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return pool, nil
}
