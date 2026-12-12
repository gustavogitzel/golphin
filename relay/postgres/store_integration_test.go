package postgres

import (
	"context"
	"testing"

	"github.com/gustavogitzel/golphin/relay"
)

// TestReadBatchNoLossUnderConcurrentCommits is the BUG 1 regression test. It
// proves that an outbox row written by a still-in-flight transaction (lower id)
// is NOT skipped when a newer transaction (higher id) commits first.
func TestReadBatchNoLossUnderConcurrentCommits(t *testing.T) {
	pool := testDB(t)
	defer pool.Close()
	store := NewStore(pool, "event_outbox")

	ctx := context.Background()

	// TX1 reserves a low id but commits LATER.
	tx1, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx1.Exec(ctx, insertOutboxSQL, "order", "a-1", int64(1), []byte{0x01}, "avro:order:1"); err != nil {
		t.Fatal(err)
	}

	// TX2 (xid > TX1) reserves a higher id and commits.
	tx2, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx2.Exec(ctx, insertOutboxSQL, "order", "a-2", int64(1), []byte{0x02}, "avro:order:1"); err != nil {
		t.Fatal(err)
	}
	if err := tx2.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	// Relay reads: with the xmin fix it must see NOTHING (TX1 is still in-flight,
	// so TX2's row — created by a newer xid — is filtered out).
	n, err := store.ReadBatch(ctx, 100, func(_ context.Context, batch []relay.OutboxEntry) error {
		t.Fatalf("handle must not run while TX1 is in-flight; got batch of %d", len(batch))
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatalf("ReadBatch() n = %d, want 0 (BUG 1: TX2 visible while TX1 in-flight)", n)
	}

	// TX1 commits.
	if err := tx1.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	// Now both are visible, in id order (a-1 first — the lower reserved id).
	var got []string
	n, err = store.ReadBatch(ctx, 100, func(_ context.Context, batch []relay.OutboxEntry) error {
		for _, e := range batch {
			got = append(got, e.AggregateKey.AggregateID)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if n != 2 {
		t.Fatalf("ReadBatch() n = %d, want 2", n)
	}
	if len(got) != 2 || got[0] != "a-1" || got[1] != "a-2" {
		t.Fatalf("order = %v, want [a-1 a-2]", got)
	}
}

func TestValidateSchema(t *testing.T) {
	pool := testDB(t)
	defer pool.Close()
	store := NewStore(pool, "event_outbox")

	if err := store.ValidateSchema(context.Background()); err != nil {
		t.Fatalf("ValidateSchema() error = %v", err)
	}
}

func TestValidateSchemaMissingTable(t *testing.T) {
	pool := testDB(t)
	defer pool.Close()
	store := NewStore(pool, "nonexistent_outbox")

	if err := store.ValidateSchema(context.Background()); err == nil {
		t.Fatal("ValidateSchema() error = nil, want table-missing error")
	}
}
