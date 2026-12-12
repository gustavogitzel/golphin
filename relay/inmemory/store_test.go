package inmemory

import (
	"context"
	"errors"
	"testing"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/relay"
)

func entry(id string, version int64) relay.OutboxEntry {
	return relay.OutboxEntry{
		AggregateKey: golphin.AggregateKey{AggregateType: "order", AggregateID: id},
		Version:      golphin.Version(version),
		Data:         []byte(id),
		SchemaID:     "avro:order:1",
	}
}

func TestReadBatchProcessesAndDeletes(t *testing.T) {
	s := NewStore()
	s.Append(entry("a", 1), entry("b", 2), entry("c", 3))

	var got [][]relay.OutboxEntry
	n, err := s.ReadBatch(context.Background(), 2, func(_ context.Context, batch []relay.OutboxEntry) error {
		got = append(got, batch)
		return nil
	})
	if err != nil {
		t.Fatalf("ReadBatch() error = %v", err)
	}
	if n != 2 {
		t.Fatalf("ReadBatch() n = %d, want 2", n)
	}
	if len(got) != 1 {
		t.Fatalf("handle calls = %d, want 1", len(got))
	}
	if len(got[0]) != 2 {
		t.Fatalf("batch len = %d, want 2", len(got[0]))
	}
	if got[0][0].AggregateKey.AggregateID != "a" || got[0][1].AggregateKey.AggregateID != "b" {
		t.Fatalf("batch order = %v, want [a b]", got[0])
	}
	if s.Len() != 1 {
		t.Fatalf("Len() = %d, want 1 after processing 2 of 3", s.Len())
	}
}

func TestReadBatchEmpty(t *testing.T) {
	s := NewStore()
	n, err := s.ReadBatch(context.Background(), 100, func(context.Context, []relay.OutboxEntry) error {
		t.Fatal("handle should not be called when empty")
		return nil
	})
	if err != nil {
		t.Fatalf("ReadBatch() error = %v", err)
	}
	if n != 0 {
		t.Fatalf("ReadBatch() n = %d, want 0", n)
	}
}

func TestReadBatchKeepsEntriesOnHandlerError(t *testing.T) {
	s := NewStore()
	s.Append(entry("a", 1), entry("b", 2))

	wantErr := errors.New("publish failed")
	n, err := s.ReadBatch(context.Background(), 100, func(context.Context, []relay.OutboxEntry) error {
		return wantErr
	})
	if !errors.Is(err, wantErr) {
		t.Fatalf("ReadBatch() error = %v, want %v", err, wantErr)
	}
	if n != 0 {
		t.Fatalf("ReadBatch() n = %d, want 0", n)
	}
	if s.Len() != 2 {
		t.Fatalf("Len() = %d, want 2 (entries kept on error)", s.Len())
	}
}

func TestReadBatchOrderPreserved(t *testing.T) {
	s := NewStore()
	s.Append(entry("a", 1), entry("b", 2), entry("c", 3), entry("d", 4))

	var order []string
	_, _ = s.ReadBatch(context.Background(), 100, func(_ context.Context, batch []relay.OutboxEntry) error {
		for _, e := range batch {
			order = append(order, e.AggregateKey.AggregateID)
		}
		return nil
	})

	want := []string{"a", "b", "c", "d"}
	if len(order) != len(want) {
		t.Fatalf("order len = %d, want %d (%v)", len(order), len(want), order)
	}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("order[%d] = %q, want %q", i, order[i], want[i])
		}
	}
}
