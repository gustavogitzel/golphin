package snapshotstore

import (
	"context"
	"errors"
	"testing"

	"github.com/gustavogitzel/golphin"
)

func buildRegistryStore(id SnapshotStoreID, priority int, repo *mockRepository, ac SnapshotStoreAccessControl) *SnapshotStore {
	s, _ := NewSnapshotStore(SnapshotStoreConfig{
		ID:                  id,
		Priority:            priority,
		AccessControl:       ac,
		Repository:          repo,
		Serializer:          jsonSerializer{},
		Deserializer:        jsonDeserializer{},
		AggregateRegistry:   newTestRegistry(),
		SupportedAggregates: map[string]struct{}{"test": {}},
	})
	return s
}

func readAccessControl(read SnapshotStoreReadAccessPolicy, rewrite SnapshotStoreRewriteAccessPolicy, write SnapshotStoreWriteAccessPolicy) SnapshotStoreAccessControl {
	return SnapshotStoreAccessControl{
		Read: SnapshotStoreReadAccessMode{
			Policy:  read,
			Rewrite: SnapshotStoreRewriteAccessMode{Policy: rewrite},
		},
		Write: SnapshotStoreWriteAccessMode{Policy: write},
	}
}

func TestNewSnapshotStoreRegistryValidation(t *testing.T) {
	if _, err := NewSnapshotStoreRegistry(SnapshotStoreRegistryConfig{AggregateRegistry: newTestRegistry()}); err == nil {
		t.Fatal("empty registry must fail")
	}
	if _, err := NewSnapshotStoreRegistry(SnapshotStoreRegistryConfig{SnapshotStores: []*SnapshotStore{}}); err == nil {
		t.Fatal("nil aggregate registry must fail")
	}

	store := buildRegistryStore("s1", 0, newMockRepository(), permissiveAccessControl())
	if _, err := NewSnapshotStoreRegistry(SnapshotStoreRegistryConfig{
		AggregateRegistry: newTestRegistry(),
		SnapshotStores:    []*SnapshotStore{store, store},
	}); err == nil {
		t.Fatal("duplicate store id must fail")
	}
}

func TestRegistryGet(t *testing.T) {
	store := buildRegistryStore("s1", 0, newMockRepository(), permissiveAccessControl())
	reg, _ := NewSnapshotStoreRegistry(SnapshotStoreRegistryConfig{
		AggregateRegistry: newTestRegistry(), SnapshotStores: []*SnapshotStore{store},
	})

	got, err := reg.Get("s1")
	if err != nil || got != store {
		t.Fatalf("Get(s1) = %v, %v; want store", got, err)
	}
	if _, err := reg.Get("missing"); err == nil {
		t.Fatal("Get(missing) must fail")
	} else if !errors.As(err, &SnapshotStoreNotFoundError{}) {
		t.Fatalf("Get(missing) err = %v, want NotFound", err)
	}
}

func TestRegistryGetByAggregate(t *testing.T) {
	high := buildRegistryStore("high", 0, newMockRepository(), permissiveAccessControl())
	low := buildRegistryStore("low", 1, newMockRepository(), permissiveAccessControl())
	reg, _ := NewSnapshotStoreRegistry(SnapshotStoreRegistryConfig{
		AggregateRegistry: newTestRegistry(), SnapshotStores: []*SnapshotStore{low, high},
	})

	stores := reg.GetByAggregate(testID("agg-1"))
	if len(stores) != 2 || stores[0].ID() != "high" || stores[1].ID() != "low" {
		t.Fatalf("GetByAggregate = %v, want [high low]", stores)
	}
}

func TestRegistrySaveFanOut(t *testing.T) {
	repoA := newMockRepository()
	repoB := newMockRepository()
	a := buildRegistryStore("a", 0, repoA, readAccessControl(SnapshotStoreReadAccessPolicyAlways, SnapshotStoreRewriteAccessPolicyNever, SnapshotStoreWriteAccessPolicyAlways))
	b := buildRegistryStore("b", 1, repoB, readAccessControl(SnapshotStoreReadAccessPolicyAlways, SnapshotStoreRewriteAccessPolicyNever, SnapshotStoreWriteAccessPolicyAlways))
	reg, _ := NewSnapshotStoreRegistry(SnapshotStoreRegistryConfig{
		AggregateRegistry: newTestRegistry(), SnapshotStores: []*SnapshotStore{a, b},
	})

	if err := RegistrySaveSnapshot(context.Background(), reg, testSnapshot(testID("agg-1"), golphin.StartVersion, "a")); err != nil {
		t.Fatalf("RegistrySaveSnapshot error: %v", err)
	}
	if repoA.savedCount() != 1 || repoB.savedCount() != 1 {
		t.Fatalf("save fan-out = a:%d b:%d, want 1 1", repoA.savedCount(), repoB.savedCount())
	}
}

func TestRegistryFindLatestVersion(t *testing.T) {
	repoA := newMockRepository()
	repoB := newMockRepository()
	a := buildRegistryStore("a", 0, repoA, readAccessControl(SnapshotStoreReadAccessPolicyAlways, SnapshotStoreRewriteAccessPolicyNever, SnapshotStoreWriteAccessPolicyAlways))
	b := buildRegistryStore("b", 1, repoB, readAccessControl(SnapshotStoreReadAccessPolicyAlways, SnapshotStoreRewriteAccessPolicyNever, SnapshotStoreWriteAccessPolicyAlways))
	reg, _ := NewSnapshotStoreRegistry(SnapshotStoreRegistryConfig{
		AggregateRegistry: newTestRegistry(), SnapshotStores: []*SnapshotStore{a, b},
	})

	id := testID("agg-1")
	save(t, a, id, golphin.StartVersion, "a")
	save(t, b, id, golphin.StartVersion.Inc(), "b")

	version, err := RegistryFindLatestVersion(context.Background(), reg, id)
	if err != nil {
		t.Fatalf("RegistryFindLatestVersion error: %v", err)
	}
	if version != golphin.StartVersion.Inc() {
		t.Fatalf("version = %d, want %d", version, golphin.StartVersion.Inc())
	}
}

func TestRegistryFindLatestSnapshotWithRewrite(t *testing.T) {
	repoCache := newMockRepository()
	repoMain := newMockRepository()

	// cache (priority 0): read ALWAYS, rewrite MISSING (gets filled from main)
	cache := buildRegistryStore("cache", 0, repoCache, readAccessControl(SnapshotStoreReadAccessPolicyAlways, SnapshotStoreRewriteAccessPolicyMissing, SnapshotStoreWriteAccessPolicyAlways))
	// main (priority 1): read MISSING, rewrite NEVER
	main := buildRegistryStore("main", 1, repoMain, readAccessControl(SnapshotStoreReadAccessPolicyMissing, SnapshotStoreRewriteAccessPolicyNever, SnapshotStoreWriteAccessPolicyAlways))
	reg, _ := NewSnapshotStoreRegistry(SnapshotStoreRegistryConfig{
		AggregateRegistry: newTestRegistry(), SnapshotStores: []*SnapshotStore{cache, main},
	})

	id := testID("agg-1")
	// Seed snapshot only on main.
	save(t, main, id, golphin.StartVersion, "a")

	snap, err := RegistryFindLatestSnapshot[testID, testRoot](context.Background(), reg, id)
	if err != nil {
		t.Fatalf("RegistryFindLatestSnapshot error: %v", err)
	}
	if snap == nil || snap.Version != golphin.StartVersion {
		t.Fatalf("latest snapshot = %+v, want version 1", snap)
	}
	// The cache must have been filled (rewrite copy-up from main).
	if repoCache.savedCount() != 1 {
		t.Fatalf("cache saves = %d, want 1 (rewrite copy-up)", repoCache.savedCount())
	}
}

func TestRegistryFindSnapshot(t *testing.T) {
	repoA := newMockRepository()
	repoB := newMockRepository()
	a := buildRegistryStore("a", 0, repoA, readAccessControl(SnapshotStoreReadAccessPolicyAlways, SnapshotStoreRewriteAccessPolicyNever, SnapshotStoreWriteAccessPolicyAlways))
	b := buildRegistryStore("b", 1, repoB, readAccessControl(SnapshotStoreReadAccessPolicyMissing, SnapshotStoreRewriteAccessPolicyNever, SnapshotStoreWriteAccessPolicyAlways))
	reg, _ := NewSnapshotStoreRegistry(SnapshotStoreRegistryConfig{
		AggregateRegistry: newTestRegistry(), SnapshotStores: []*SnapshotStore{a, b},
	})

	id := testID("agg-1")
	save(t, b, id, golphin.StartVersion, "a")

	snap, err := RegistryFindSnapshot[testID, testRoot](context.Background(), reg, id, golphin.StartVersion)
	if err != nil {
		t.Fatalf("RegistryFindSnapshot error: %v", err)
	}
	if snap == nil || snap.Root.Value != "a" {
		t.Fatalf("snapshot = %+v, want value a", snap)
	}
}

func TestRegistryFindLatestSnapshotAfterVersion(t *testing.T) {
	repoA := newMockRepository()
	repoB := newMockRepository()
	a := buildRegistryStore("a", 0, repoA, readAccessControl(SnapshotStoreReadAccessPolicyAlways, SnapshotStoreRewriteAccessPolicyNever, SnapshotStoreWriteAccessPolicyAlways))
	b := buildRegistryStore("b", 1, repoB, readAccessControl(SnapshotStoreReadAccessPolicyMissing, SnapshotStoreRewriteAccessPolicyNever, SnapshotStoreWriteAccessPolicyAlways))
	reg, _ := NewSnapshotStoreRegistry(SnapshotStoreRegistryConfig{
		AggregateRegistry: newTestRegistry(), SnapshotStores: []*SnapshotStore{a, b},
	})

	id := testID("agg-1")
	save(t, b, id, golphin.StartVersion.Inc(), "b")

	snap, err := RegistryFindLatestSnapshotAfterVersion[testID, testRoot](context.Background(), reg, id, golphin.StartVersion)
	if err != nil {
		t.Fatalf("RegistryFindLatestSnapshotAfterVersion error: %v", err)
	}
	if snap == nil || snap.Version != golphin.StartVersion.Inc() {
		t.Fatalf("snapshot = %+v, want version 2", snap)
	}
}

func TestRegistryFindLatestSnapshotUpToVersion(t *testing.T) {
	repoA := newMockRepository()
	repoB := newMockRepository()
	a := buildRegistryStore("a", 0, repoA, readAccessControl(SnapshotStoreReadAccessPolicyAlways, SnapshotStoreRewriteAccessPolicyNever, SnapshotStoreWriteAccessPolicyAlways))
	b := buildRegistryStore("b", 1, repoB, readAccessControl(SnapshotStoreReadAccessPolicyMissing, SnapshotStoreRewriteAccessPolicyNever, SnapshotStoreWriteAccessPolicyAlways))
	reg, _ := NewSnapshotStoreRegistry(SnapshotStoreRegistryConfig{
		AggregateRegistry: newTestRegistry(), SnapshotStores: []*SnapshotStore{a, b},
	})

	id := testID("agg-1")
	save(t, a, id, golphin.StartVersion, "a")
	save(t, b, id, golphin.StartVersion.Inc(), "b")

	snap, err := RegistryFindLatestSnapshotUpToVersion[testID, testRoot](context.Background(), reg, id, golphin.StartVersion)
	if err != nil {
		t.Fatalf("RegistryFindLatestSnapshotUpToVersion error: %v", err)
	}
	if snap == nil || snap.Version != golphin.StartVersion {
		t.Fatalf("snapshot = %+v, want version 1", snap)
	}
}

func TestRegistryFindLatestSnapshotReadAfter(t *testing.T) {
	repoCache := newMockRepository()
	repoMain := newMockRepository()
	cache := buildRegistryStore("cache", 0, repoCache, readAccessControl(SnapshotStoreReadAccessPolicyAlways, SnapshotStoreRewriteAccessPolicyNever, SnapshotStoreWriteAccessPolicyAlways))
	main := buildRegistryStore("main", 1, repoMain, readAccessControl(SnapshotStoreReadAccessPolicyAlways, SnapshotStoreRewriteAccessPolicyNever, SnapshotStoreWriteAccessPolicyAlways))
	reg, _ := NewSnapshotStoreRegistry(SnapshotStoreRegistryConfig{
		AggregateRegistry: newTestRegistry(), SnapshotStores: []*SnapshotStore{cache, main},
	})

	id := testID("agg-1")
	// cache has v1, main has v2 → main is read "after v1".
	save(t, cache, id, golphin.StartVersion, "a")
	save(t, main, id, golphin.StartVersion.Inc(), "b")

	snap, err := RegistryFindLatestSnapshot[testID, testRoot](context.Background(), reg, id)
	if err != nil {
		t.Fatalf("RegistryFindLatestSnapshot error: %v", err)
	}
	if snap == nil || snap.Version != golphin.StartVersion.Inc() {
		t.Fatalf("latest snapshot = %+v, want version 2", snap)
	}
}

func TestRegistryFindLatestVersionMismatch(t *testing.T) {
	store := buildRegistryStore("a", 0, newMockRepository(), permissiveAccessControl())
	reg, _ := NewSnapshotStoreRegistry(SnapshotStoreRegistryConfig{
		AggregateRegistry: newTestRegistry(),
		SnapshotStores:    []*SnapshotStore{store},
	})

	_, err := RegistryFindLatestVersion(context.Background(), reg, orderID("o-1"))
	var mismatch SnapshotStoreMismatchError
	if !errors.As(err, &mismatch) {
		t.Fatalf("err = %v, want MismatchError", err)
	}
}

func TestRegistryRewriteFailure(t *testing.T) {
	repoCache := newMockRepository()
	repoCache.saveErr = errors.New("rewrite failed")
	repoMain := newMockRepository()

	// cache (priority 0): rewrite MISSING with allowFailure=false → rewrite
	// failure must propagate.
	cache := buildRegistryStore("cache", 0, repoCache, SnapshotStoreAccessControl{
		Read: SnapshotStoreReadAccessMode{
			Policy:  SnapshotStoreReadAccessPolicyAlways,
			Rewrite: SnapshotStoreRewriteAccessMode{Policy: SnapshotStoreRewriteAccessPolicyMissing},
		},
		Write: SnapshotStoreWriteAccessMode{Policy: SnapshotStoreWriteAccessPolicyAlways},
	})
	main := buildRegistryStore("main", 1, repoMain, readAccessControl(SnapshotStoreReadAccessPolicyMissing, SnapshotStoreRewriteAccessPolicyNever, SnapshotStoreWriteAccessPolicyAlways))
	reg, _ := NewSnapshotStoreRegistry(SnapshotStoreRegistryConfig{
		AggregateRegistry: newTestRegistry(), SnapshotStores: []*SnapshotStore{cache, main},
	})

	id := testID("agg-1")
	save(t, main, id, golphin.StartVersion, "a")

	_, err := RegistryFindLatestSnapshot[testID, testRoot](context.Background(), reg, id)
	if err == nil {
		t.Fatal("expected rewrite failure to propagate")
	}
}
