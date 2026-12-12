package snapshotbus

import (
	"context"
	"reflect"
	"time"

	"github.com/gustavogitzel/golphin"
)

type testAggregateID string

func (id testAggregateID) String() string { return string(id) }

type testRoot struct {
	id string
}

func (r testRoot) ID() testAggregateID { return testAggregateID(r.id) }

var _ golphin.AggregateRoot[testAggregateID] = testRoot{}

func newTestSnapshot(version golphin.Version) golphin.AggregateSnapshot[testAggregateID, testRoot] {
	return golphin.AggregateSnapshot[testAggregateID, testRoot]{
		Root:    testRoot{id: "o1"},
		Version: version,
		TakenOn: time.Now(),
	}
}

type stubDispatcher struct {
	dispatched []DispatchedSnapshot[testAggregateID, testRoot]
	err        error
}

func (d *stubDispatcher) Dispatch(_ context.Context, s DispatchedSnapshot[testAggregateID, testRoot]) error {
	d.dispatched = append(d.dispatched, s)
	return d.err
}

type stubHandler struct {
	handled []golphin.AggregateSnapshot[testAggregateID, testRoot]
	err     error
}

func (h *stubHandler) Handle(_ context.Context, s golphin.AggregateSnapshot[testAggregateID, testRoot]) error {
	h.handled = append(h.handled, s)
	return h.err
}

type stubAggregateRegistry struct {
	metadataByName map[string]golphin.AggregateMetadata
	err            error
}

func newStubRegistry() *stubAggregateRegistry {
	return &stubAggregateRegistry{
		metadataByName: map[string]golphin.AggregateMetadata{"order": {Name: "order", IDType: reflect.TypeOf(testAggregateID(""))}},
	}
}

func (r *stubAggregateRegistry) FindByName(name string) (golphin.AggregateMetadata, error) {
	if r.err != nil {
		return golphin.AggregateMetadata{}, r.err
	}
	if m, ok := r.metadataByName[name]; ok {
		return m, nil
	}
	return golphin.AggregateMetadata{}, golphin.AggregateMetadataNotFoundError{Name: name}
}

func (r *stubAggregateRegistry) FindByAggregateID(id golphin.AggregateID) (golphin.AggregateMetadata, error) {
	if r.err != nil {
		return golphin.AggregateMetadata{}, r.err
	}
	return r.FindByName("order")
}
