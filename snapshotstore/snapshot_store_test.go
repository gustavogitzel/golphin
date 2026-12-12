package snapshotstore

import (
	"context"
	"errors"
	"testing"

	"github.com/gustavogitzel/golphin"
)

func TestSaveAndFindSnapshotRoundTrip(t *testing.T) {
	repo := newMockRepository()
	store := newTestStore(repo, permissiveAccessControl())
	id := testID("agg-1")

	if err := SaveSnapshot(context.Background(), store, testSnapshot(id, golphin.StartVersion, "a")); err != nil {
		t.Fatalf("SaveSnapshot error: %v", err)
	}

	snap, err := FindSnapshot[testID, testRoot](context.Background(), store, id, golphin.StartVersion)
	if err != nil {
		t.Fatalf("FindSnapshot error: %v", err)
	}
	if snap == nil {
		t.Fatal("FindSnapshot must find the saved snapshot")
	}
	if snap.Root.Value != "a" {
		t.Fatalf("snapshot root value = %q, want a", snap.Root.Value)
	}
	if snap.Version != golphin.StartVersion {
		t.Fatalf("snapshot version = %d, want %d", snap.Version, golphin.StartVersion)
	}
}

func TestFindSnapshotNotFound(t *testing.T) {
	repo := newMockRepository()
	store := newTestStore(repo, permissiveAccessControl())

	snap, err := FindSnapshot[testID, testRoot](context.Background(), store, testID("agg-1"), golphin.StartVersion)
	if err != nil {
		t.Fatalf("FindSnapshot error: %v", err)
	}
	if snap != nil {
		t.Fatal("FindSnapshot must return nil when absent")
	}
}

func TestSaveSnapshotInvalidVersion(t *testing.T) {
	repo := newMockRepository()
	store := newTestStore(repo, permissiveAccessControl())

	err := SaveSnapshot(context.Background(), store, testSnapshot(testID("agg-1"), golphin.MinVersion, "a"))
	var ive golphin.InvalidVersionError
	if !errors.As(err, &ive) {
		t.Fatalf("err = %v, want InvalidVersionError", err)
	}
}

func TestSaveSnapshotUnsupportedAggregate(t *testing.T) {
	repo := newMockRepository()
	store := newTestStore(repo, permissiveAccessControl())

	root := orderRoot{id: "o-1"}
	err := SaveSnapshot(context.Background(), store, golphin.AggregateSnapshot[orderID, orderRoot]{
		Root: root, Version: golphin.StartVersion,
	})
	var uae SnapshotStoreUnsupportedAggregateError
	if !errors.As(err, &uae) {
		t.Fatalf("err = %v, want UnsupportedAggregateError", err)
	}
}

func TestSaveSnapshotConcurrency(t *testing.T) {
	repo := newMockRepository()
	repo.saveErr = SnapshotStoreOptimisticConcurrencyError{
		SnapshotID:     golphin.AggregateKey{AggregateType: "test", AggregateID: "agg-1"},
		CurrentVersion: 5,
	}
	store := newTestStore(repo, permissiveAccessControl())

	err := SaveSnapshot(context.Background(), store, testSnapshot(testID("agg-1"), golphin.StartVersion, "a"))
	var ce SnapshotStoreConcurrencyError
	if !errors.As(err, &ce) {
		t.Fatalf("err = %v, want SnapshotStoreConcurrencyError", err)
	}
	if ce.CurrentVersion != 5 {
		t.Fatalf("currentVersion = %d, want 5", ce.CurrentVersion)
	}
	if ce.ExpectedVersion != golphin.MinVersion {
		t.Fatalf("expectedVersion = %d, want %d", ce.ExpectedVersion, golphin.MinVersion)
	}
}

func TestFindLatestVersion(t *testing.T) {
	repo := newMockRepository()
	store := newTestStore(repo, permissiveAccessControl())
	id := testID("agg-1")

	save(t, store, id, golphin.StartVersion, "a")
	save(t, store, id, golphin.StartVersion.Inc(), "b")

	version, err := FindLatestVersion(context.Background(), store, id)
	if err != nil {
		t.Fatalf("FindLatestVersion error: %v", err)
	}
	if version != golphin.StartVersion.Inc() {
		t.Fatalf("version = %d, want %d", version, golphin.StartVersion.Inc())
	}
}

func TestFindLatestVersionEmpty(t *testing.T) {
	repo := newMockRepository()
	store := newTestStore(repo, permissiveAccessControl())

	version, err := FindLatestVersion(context.Background(), store, testID("agg-1"))
	if err != nil {
		t.Fatalf("FindLatestVersion error: %v", err)
	}
	if version != golphin.MinVersion {
		t.Fatalf("version = %d, want %d", version, golphin.MinVersion)
	}
}

func TestFindLatestSnapshot(t *testing.T) {
	repo := newMockRepository()
	store := newTestStore(repo, permissiveAccessControl())
	id := testID("agg-1")

	save(t, store, id, golphin.StartVersion, "a")
	save(t, store, id, golphin.StartVersion.Inc(), "b")

	snap, err := FindLatestSnapshot[testID, testRoot](context.Background(), store, id)
	if err != nil {
		t.Fatalf("FindLatestSnapshot error: %v", err)
	}
	if snap == nil || snap.Version != golphin.StartVersion.Inc() || snap.Root.Value != "b" {
		t.Fatalf("latest snapshot = %+v, want version 2 value b", snap)
	}
}

func TestFindLatestSnapshotAfterVersion(t *testing.T) {
	repo := newMockRepository()
	store := newTestStore(repo, permissiveAccessControl())
	id := testID("agg-1")

	save(t, store, id, golphin.StartVersion, "a")
	save(t, store, id, golphin.StartVersion.Inc(), "b")

	snap, err := FindLatestSnapshotAfterVersion[testID, testRoot](context.Background(), store, id, golphin.StartVersion)
	if err != nil {
		t.Fatalf("FindLatestSnapshotAfterVersion error: %v", err)
	}
	if snap == nil || snap.Version != golphin.StartVersion.Inc() {
		t.Fatalf("after version snapshot = %+v, want version 2", snap)
	}
}

func TestFindLatestSnapshotUpToVersion(t *testing.T) {
	repo := newMockRepository()
	store := newTestStore(repo, permissiveAccessControl())
	id := testID("agg-1")

	save(t, store, id, golphin.StartVersion, "a")
	save(t, store, id, golphin.StartVersion.Inc(), "b")

	snap, err := FindLatestSnapshotUpToVersion[testID, testRoot](context.Background(), store, id, golphin.StartVersion)
	if err != nil {
		t.Fatalf("FindLatestSnapshotUpToVersion error: %v", err)
	}
	if snap == nil || snap.Version != golphin.StartVersion {
		t.Fatalf("up to version snapshot = %+v, want version 1", snap)
	}
}

func TestDeleteSnapshot(t *testing.T) {
	repo := newMockRepository()
	store := newTestStore(repo, permissiveAccessControl())
	id := testID("agg-1")

	save(t, store, id, golphin.StartVersion, "a")
	if err := DeleteSnapshot(context.Background(), store, id, golphin.StartVersion); err != nil {
		t.Fatalf("DeleteSnapshot error: %v", err)
	}
	if snap, _ := FindSnapshot[testID, testRoot](context.Background(), store, id, golphin.StartVersion); snap != nil {
		t.Fatal("snapshot must be deleted")
	}
}

func TestDeleteSnapshots(t *testing.T) {
	repo := newMockRepository()
	store := newTestStore(repo, permissiveAccessControl())
	id := testID("agg-1")

	save(t, store, id, golphin.StartVersion, "a")
	save(t, store, id, golphin.StartVersion.Inc(), "b")
	if err := DeleteSnapshots(context.Background(), store, id); err != nil {
		t.Fatalf("DeleteSnapshots error: %v", err)
	}
	if version, _ := FindLatestVersion(context.Background(), store, id); version != golphin.MinVersion {
		t.Fatalf("version = %d, want %d", version, golphin.MinVersion)
	}
}

func TestDeleteSnapshotInvalidVersion(t *testing.T) {
	repo := newMockRepository()
	store := newTestStore(repo, permissiveAccessControl())

	err := DeleteSnapshot(context.Background(), store, testID("agg-1"), golphin.MinVersion)
	var ive golphin.InvalidVersionError
	if !errors.As(err, &ive) {
		t.Fatalf("err = %v, want InvalidVersionError", err)
	}
}

func TestNewSnapshotStoreValidation(t *testing.T) {
	registry := newTestRegistry()
	repo := newMockRepository()

	if _, err := NewSnapshotStore(SnapshotStoreConfig{}); err == nil {
		t.Fatal("empty config must fail")
	}
	if _, err := NewSnapshotStore(SnapshotStoreConfig{
		ID: "s1", Repository: repo, Serializer: jsonSerializer{}, Deserializer: jsonDeserializer{},
		AggregateRegistry: registry, SupportedAggregates: map[string]struct{}{"test": {}},
	}); err != nil {
		t.Fatalf("valid config must succeed: %v", err)
	}
	if _, err := NewSnapshotStore(SnapshotStoreConfig{
		ID: "s1", Repository: repo, Serializer: jsonSerializer{}, Deserializer: jsonDeserializer{},
		AggregateRegistry: registry, SupportedAggregates: map[string]struct{}{},
	}); err == nil {
		t.Fatal("no supported aggregate must fail")
	}
}

func TestSnapshotStoreMiddlewareWrapsSave(t *testing.T) {
	repo := newMockRepository()
	store := newTestStore(repo, permissiveAccessControl())

	calls := 0
	store.middlewares = []SnapshotStoreMiddleware{
		{SaveSnapshot: func(next SaveFunc) SaveFunc {
			return func(ctx context.Context, id SnapshotStoreID, aggregateID golphin.AggregateID, raw RawAggregateSnapshot) error {
				calls++
				return next(ctx, id, aggregateID, raw)
			}
		}},
	}

	save(t, store, testID("agg-1"), golphin.StartVersion, "a")
	if calls != 1 {
		t.Fatalf("decorator calls = %d, want 1", calls)
	}
	if repo.savedCount() != 1 {
		t.Fatal("decorator must still delegate to next")
	}
}

func save(t *testing.T, store *SnapshotStore, id testID, version golphin.Version, value string) {
	t.Helper()
	if err := SaveSnapshot(context.Background(), store, testSnapshot(id, version, value)); err != nil {
		t.Fatalf("SaveSnapshot version %d: %v", version, err)
	}
}
