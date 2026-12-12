package postgres

import (
	"context"
	"testing"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/relay"
	"github.com/gustavogitzel/golphin/snapshotstore"
	"github.com/gustavogitzel/golphin/storage"
)

func TestSnapshotValidateSchema(t *testing.T) {
	pool := testDB(t)
	defer pool.Close()
	store := NewStore(pool, "snapshot_outbox")

	if err := store.ValidateSchema(context.Background()); err != nil {
		t.Fatalf("ValidateSchema() error = %v", err)
	}
}

// TestSnapshotOutboxMiddlewareRoundTrip proves the snapshot middleware writes to
// snapshot_outbox in its transaction, and the shared relay.Store reads it back
// and deletes it.
func TestSnapshotOutboxMiddlewareRoundTrip(t *testing.T) {
	pool := testDB(t)
	defer pool.Close()

	ctx := context.Background()

	// Simulate a command handler owning the transaction: Begin → WithTx → save.
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	txCtx := storage.WithTx(ctx, tx)

	mw := NewSnapshotOutboxAppendMiddleware(pool, "snapshot_outbox")
	wrapped := mw(func(ctx context.Context, id snapshotstore.SnapshotStoreID, aggregateID golphin.AggregateID, raw snapshotstore.RawAggregateSnapshot) error {
		return nil // the real SaveSnapshot would run here (in the ambient tx)
	})

	raw := snapshotstore.RawAggregateSnapshot{
		SnapshotID: golphin.AggregateKey{AggregateType: "order", AggregateID: "a-1"},
		Version:    golphin.Version(7),
		Schema:     "avro:order:1",
		Data:       []byte("snapshot-bytes"),
	}
	if err := wrapped(txCtx, "store-1", nil, raw); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	// The shared store reads the entry back, then deletes it.
	store := NewStore(pool, "snapshot_outbox")
	var got []relay.OutboxEntry
	n, err := store.ReadBatch(ctx, 100, func(_ context.Context, batch []relay.OutboxEntry) error {
		got = append(got, batch...)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("ReadBatch() n = %d, want 1", n)
	}
	if len(got) != 1 {
		t.Fatalf("handle entries = %d, want 1", len(got))
	}
	e := got[0]
	if e.AggregateKey.AggregateType != "order" || e.AggregateKey.AggregateID != "a-1" {
		t.Fatalf("entry key = %v, want order:a-1", e.AggregateKey)
	}
	if e.Version.ToInt64() != 7 {
		t.Fatalf("entry version = %d, want 7", e.Version.ToInt64())
	}
	if string(e.Data) != "snapshot-bytes" {
		t.Fatalf("entry data = %q, want %q", string(e.Data), "snapshot-bytes")
	}

	// Outbox is drained after the successful delete.
	if n, err := store.ReadBatch(ctx, 100, func(context.Context, []relay.OutboxEntry) error { return nil }); err != nil || n != 0 {
		t.Fatalf("second ReadBatch() = (%d, %v), want (0, nil)", n, err)
	}
}
