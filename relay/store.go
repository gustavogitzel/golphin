package relay

import "context"

// Store is the persistence abstraction of the outbox. It is backend-agnostic:
// inmemory, postgres, dynamo, scylla, ... each implement the same contract.
//
// Contract of ReadBatch:
//
//  1. Reads up to batchSize entries, in a region the backend protects against
//     concurrent readers (Postgres: SELECT FOR UPDATE SKIP LOCKED inside a TX;
//     inmemory: a mutex; dynamo/scylla: a lease).
//  2. Calls handle(ctx, batch).
//  3. If handle returns nil, removes the entries atomically (Postgres: DELETE in
//     the same TX; inmemory: slice deletion).
//  4. If handle returns an error, the entries stay in the outbox (rollback /
//     no-delete) so the next cycle retries them.
//
// It returns (n, err) where n is how many entries were successfully processed
// (and removed). A nil error with n == 0 means the outbox is empty.
type Store interface {
	ReadBatch(
		ctx context.Context,
		batchSize int,
		handle func(context.Context, []OutboxEntry) error,
	) (int, error)
}
