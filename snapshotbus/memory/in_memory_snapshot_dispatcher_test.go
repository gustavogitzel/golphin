package memory

import (
	"context"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/snapshotbus"
)

type testAggregateID string

func (id testAggregateID) String() string        { return string(id) }
func (id testAggregateID) AggregateType() string { return "order" }

type testRoot struct{ id string }

func (r testRoot) ID() testAggregateID { return testAggregateID(r.id) }

type stubHandlerRegistry struct {
	handled []snapshotbus.HandledSnapshot[testAggregateID, testRoot]
	err     error
}

func (r *stubHandlerRegistry) Handle(_ context.Context, s snapshotbus.HandledSnapshot[testAggregateID, testRoot]) error {
	r.handled = append(r.handled, s)
	return r.err
}

func TestInMemorySnapshotDispatcherDispatch(t *testing.T) {
	registry := &stubHandlerRegistry{}
	d := NewInMemorySnapshotDispatcher[testAggregateID, testRoot](registry)

	dispatched := snapshotbus.DispatchedSnapshot[testAggregateID, testRoot]{
		Snapshot: golphin.AggregateSnapshot[testAggregateID, testRoot]{
			Root:    testRoot{id: "o1"},
			Version: 5,
			TakenOn: time.Now(),
		},
		DispatchedOn: time.Now(),
		AggregateKey: golphin.AggregateKey{AggregateType: "order", AggregateID: "o1"},
	}

	if err := d.Dispatch(context.Background(), dispatched); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if len(registry.handled) != 1 {
		t.Fatalf("handled = %d, want 1", len(registry.handled))
	}
	if got := registry.handled[0].Dispatched.Snapshot.Version; got != 5 {
		t.Fatalf("handled version = %d, want 5", got)
	}
}
