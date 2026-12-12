package eventstore

import (
	"context"
	"errors"
	"testing"

	"github.com/gustavogitzel/golphin"
)

func buildRegistryStore(id EventStoreID, priority int, repo *mockRepository, ac EventStoreAccessControl, registry *golphin.AggregateRegistry) *EventStore {
	s, _ := NewEventStore(EventStoreConfig{
		ID:                  id,
		Priority:            priority,
		AccessControl:       ac,
		Repository:          repo,
		Serializer:          jsonSerializer{},
		Deserializer:        jsonDeserializer{},
		AggregateRegistry:   registry,
		SupportedAggregates: map[string]struct{}{"test": {}},
	})
	return s
}

func readAccessControl(read EventStoreReadAccessPolicy, rewrite EventStoreRewriteAccessPolicy, write EventStoreWriteAccessPolicy) EventStoreAccessControl {
	return EventStoreAccessControl{
		Read: EventStoreReadAccessMode{
			Policy:  read,
			Rewrite: EventStoreRewriteAccessMode{Policy: rewrite},
		},
		Write: EventStoreWriteAccessMode{Policy: write, Constraints: unlimitedWriteConstraints()},
	}
}

func TestNewEventStoreRegistryValidation(t *testing.T) {
	registry := newTestRegistry()

	if _, err := NewEventStoreRegistry(EventStoreRegistryConfig{AggregateRegistry: registry}); err == nil {
		t.Fatal("empty registry must fail")
	}
	if _, err := NewEventStoreRegistry(EventStoreRegistryConfig{EventStores: []*EventStore{}}); err == nil {
		t.Fatal("nil aggregate registry must fail")
	}

	store := buildRegistryStore("s1", 0, newMockRepository(), permissiveAccessControl(), registry)
	if _, err := NewEventStoreRegistry(EventStoreRegistryConfig{
		AggregateRegistry: registry,
		EventStores:       []*EventStore{store, store},
	}); err == nil {
		t.Fatal("duplicate store id must fail")
	}
}

func TestRegistryGet(t *testing.T) {
	registry := newTestRegistry()
	store := buildRegistryStore("s1", 0, newMockRepository(), permissiveAccessControl(), registry)
	reg, _ := NewEventStoreRegistry(EventStoreRegistryConfig{AggregateRegistry: registry, EventStores: []*EventStore{store}})

	got, err := reg.Get("s1")
	if err != nil || got != store {
		t.Fatalf("Get(s1) = %v, %v; want store", got, err)
	}
	if _, err := reg.Get("missing"); err == nil {
		t.Fatal("Get(missing) must fail")
	} else if !errors.As(err, &EventStoreNotFoundError{}) {
		t.Fatalf("Get(missing) err = %v, want NotFound", err)
	}
}

func TestRegistryGetByAggregate(t *testing.T) {
	registry := newTestRegistry()
	high := buildRegistryStore("high", 0, newMockRepository(), permissiveAccessControl(), registry)
	low := buildRegistryStore("low", 1, newMockRepository(), permissiveAccessControl(), registry)
	reg, _ := NewEventStoreRegistry(EventStoreRegistryConfig{AggregateRegistry: registry, EventStores: []*EventStore{low, high}})

	stores := reg.GetByAggregate(testID("agg-1"))
	if len(stores) != 2 || stores[0].ID() != "high" || stores[1].ID() != "low" {
		t.Fatalf("GetByAggregate = %v, want [high low]", stores)
	}
}

func TestRegistryAppendFanOut(t *testing.T) {
	registry := newTestRegistry()
	repoA := newMockRepository()
	repoB := newMockRepository()
	a := buildRegistryStore("a", 0, repoA, readAccessControl(EventStoreReadAccessPolicyAlways, EventStoreRewriteAccessPolicyNever, EventStoreWriteAccessPolicyAlways), registry)
	b := buildRegistryStore("b", 1, repoB, readAccessControl(EventStoreReadAccessPolicyAlways, EventStoreRewriteAccessPolicyNever, EventStoreWriteAccessPolicyAlways), registry)
	reg, _ := NewEventStoreRegistry(EventStoreRegistryConfig{AggregateRegistry: registry, EventStores: []*EventStore{a, b}})

	id := testID("agg-1")
	esv := golphin.EventStreamVersion[testID, testEvent]{
		AggregateID: id,
		Version:     golphin.StartVersion,
		Events:      []testEvent{newTestEvent(id, "a")},
	}
	if err := RegistryAppendToStream(context.Background(), reg, esv); err != nil {
		t.Fatalf("RegistryAppendToStream error: %v", err)
	}
	if repoA.appendedCount() != 1 || repoB.appendedCount() != 1 {
		t.Fatalf("append fan-out = a:%d b:%d, want 1 1", repoA.appendedCount(), repoB.appendedCount())
	}
}

func TestRegistryFindLatestVersion(t *testing.T) {
	registry := newTestRegistry()
	repoA := newMockRepository()
	repoB := newMockRepository()
	a := buildRegistryStore("a", 0, repoA, readAccessControl(EventStoreReadAccessPolicyAlways, EventStoreRewriteAccessPolicyNever, EventStoreWriteAccessPolicyAlways), registry)
	b := buildRegistryStore("b", 1, repoB, readAccessControl(EventStoreReadAccessPolicyAlways, EventStoreRewriteAccessPolicyNever, EventStoreWriteAccessPolicyAlways), registry)
	reg, _ := NewEventStoreRegistry(EventStoreRegistryConfig{AggregateRegistry: registry, EventStores: []*EventStore{a, b}})

	id := testID("agg-1")
	appendVersion(t, a, id, golphin.StartVersion, "a")
	appendVersion(t, b, id, golphin.StartVersion.Inc(), "b")

	version, err := RegistryFindLatestVersion(context.Background(), reg, id)
	if err != nil {
		t.Fatalf("RegistryFindLatestVersion error: %v", err)
	}
	if version != golphin.StartVersion.Inc() {
		t.Fatalf("version = %d, want %d", version, golphin.StartVersion.Inc())
	}
}

func TestRegistryLoadFanOutWithRewrite(t *testing.T) {
	registry := newTestRegistry()
	repoCache := newMockRepository()
	repoMain := newMockRepository()

	// cache (priority 0): read ALWAYS, rewrite MISSING (gets filled from main)
	cache := buildRegistryStore("cache", 0, repoCache, readAccessControl(EventStoreReadAccessPolicyAlways, EventStoreRewriteAccessPolicyMissing, EventStoreWriteAccessPolicyAlways), registry)
	// main (priority 1): read MISSING, rewrite NEVER
	main := buildRegistryStore("main", 1, repoMain, readAccessControl(EventStoreReadAccessPolicyMissing, EventStoreRewriteAccessPolicyNever, EventStoreWriteAccessPolicyAlways), registry)
	reg, _ := NewEventStoreRegistry(EventStoreRegistryConfig{AggregateRegistry: registry, EventStores: []*EventStore{cache, main}})

	id := testID("agg-1")
	// Seed version 1 only on main.
	appendVersion(t, main, id, golphin.StartVersion, "a")

	stream, err := RegistryLoadEventStream[testID, testEvent](context.Background(), reg, id)
	if err != nil {
		t.Fatalf("RegistryLoadEventStream error: %v", err)
	}
	versions := stream.Versions()
	if len(versions) != 1 || versions[0].Version != golphin.StartVersion {
		t.Fatalf("loaded versions = %v, want [1]", versions)
	}
	// The cache must have been filled (rewrite copy-up from main).
	if repoCache.appendedCount() != 1 {
		t.Fatalf("cache appends = %d, want 1 (rewrite copy-up)", repoCache.appendedCount())
	}
}
