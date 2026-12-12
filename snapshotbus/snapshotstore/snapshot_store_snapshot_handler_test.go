package snapshotstore

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/serialization"
	sstore "github.com/gustavogitzel/golphin/snapshotstore"
)

type testAggregateID string

func (id testAggregateID) String() string { return string(id) }

type testRoot struct{ id string }

func (r testRoot) ID() testAggregateID { return testAggregateID(r.id) }

type mockSnapshotRepository struct {
	saved   []sstore.RawAggregateSnapshot
	saveErr error
}

func (r *mockSnapshotRepository) PersistenceMode() sstore.SnapshotPersistenceMode {
	return sstore.AllVersions
}
func (r *mockSnapshotRepository) ValidateSchema(context.Context) error { return nil }

func (r *mockSnapshotRepository) SaveSnapshot(_ context.Context, s sstore.RawAggregateSnapshot) error {
	if r.saveErr != nil {
		return r.saveErr
	}
	r.saved = append(r.saved, s)
	return nil
}

func (r *mockSnapshotRepository) ReadSnapshot(context.Context, golphin.AggregateKey, golphin.Version) (*sstore.RawAggregateSnapshot, error) {
	return nil, nil
}
func (r *mockSnapshotRepository) ReadLatestSnapshot(context.Context, golphin.AggregateKey) (*sstore.RawAggregateSnapshot, error) {
	return nil, nil
}
func (r *mockSnapshotRepository) ReadLatestSnapshotAfterVersion(context.Context, golphin.AggregateKey, golphin.Version) (*sstore.RawAggregateSnapshot, error) {
	return nil, nil
}
func (r *mockSnapshotRepository) ReadLatestSnapshotUpToVersion(context.Context, golphin.AggregateKey, golphin.Version) (*sstore.RawAggregateSnapshot, error) {
	return nil, nil
}
func (r *mockSnapshotRepository) ReadLatestVersion(context.Context, golphin.AggregateKey) (golphin.Version, error) {
	return golphin.MinVersion, nil
}
func (r *mockSnapshotRepository) RemoveSnapshot(context.Context, golphin.AggregateKey, golphin.Version) error {
	return nil
}
func (r *mockSnapshotRepository) RemoveSnapshots(context.Context, golphin.AggregateKey) error {
	return nil
}

type stubSerializer struct{}

func (stubSerializer) Serialize(_ context.Context, _ any) (serialization.SerializedData, error) {
	return serialization.SerializedData{Data: []byte("s"), Encoding: serialization.BINARY, Provider: serialization.AVRO, SchemaType: "order", SchemaVersion: "1"}, nil
}

type stubDeserializer struct{}

func (stubDeserializer) Deserialize(_ context.Context, _ serialization.SerializedData, _ any) error {
	return nil
}

func newRegistry(repo sstore.SnapshotRepository) *sstore.SnapshotStoreRegistry {
	aggregateRegistry, _ := golphin.NewAggregateRegistry(
		golphin.Register("order", func(s string) testAggregateID { return testAggregateID(s) }),
	)
	store, _ := sstore.NewSnapshotStore(sstore.SnapshotStoreConfig{
		ID: "snap-1",
		AccessControl: sstore.SnapshotStoreAccessControl{
			Read: sstore.SnapshotStoreReadAccessMode{
				Policy:  sstore.SnapshotStoreReadAccessPolicyAlways,
				Rewrite: sstore.SnapshotStoreRewriteAccessMode{Policy: sstore.SnapshotStoreRewriteAccessPolicyNever},
			},
			Write: sstore.SnapshotStoreWriteAccessMode{Policy: sstore.SnapshotStoreWriteAccessPolicyAlways},
		},
		Repository:          repo,
		Serializer:          stubSerializer{},
		Deserializer:        stubDeserializer{},
		AggregateRegistry:   aggregateRegistry,
		SupportedAggregates: map[string]struct{}{"order": {}},
	})
	registry, _ := sstore.NewSnapshotStoreRegistry(sstore.SnapshotStoreRegistryConfig{
		AggregateRegistry: aggregateRegistry,
		SnapshotStores:    []*sstore.SnapshotStore{store},
	})
	return registry
}

func newSnapshot() golphin.AggregateSnapshot[testAggregateID, testRoot] {
	return golphin.AggregateSnapshot[testAggregateID, testRoot]{
		Root:    testRoot{id: "o1"},
		Version: 5,
		TakenOn: time.Now(),
	}
}

func TestSnapshotStoreSnapshotHandlerSaves(t *testing.T) {
	repo := &mockSnapshotRepository{}
	handler := NewSnapshotStoreSnapshotHandler[testAggregateID, testRoot](newRegistry(repo))

	if err := handler.Handle(context.Background(), newSnapshot()); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if len(repo.saved) != 1 {
		t.Fatalf("saved = %d, want 1", len(repo.saved))
	}
	if got := repo.saved[0].Version; got != 5 {
		t.Fatalf("saved version = %d, want 5", got)
	}
}

func TestSnapshotStoreSnapshotHandlerSwallowsConcurrency(t *testing.T) {
	repo := &mockSnapshotRepository{saveErr: sstore.SnapshotStoreOptimisticConcurrencyError{
		SnapshotID:     golphin.AggregateKey{AggregateType: "order", AggregateID: "o1"},
		CurrentVersion: 6,
		Cause:          errors.New("boom"),
	}}
	handler := NewSnapshotStoreSnapshotHandler[testAggregateID, testRoot](newRegistry(repo))

	if err := handler.Handle(context.Background(), newSnapshot()); err != nil {
		t.Fatalf("Handle: %v (concurrency error must be swallowed)", err)
	}
}
