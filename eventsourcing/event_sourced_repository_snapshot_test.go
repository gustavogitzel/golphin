package eventsourcing

import (
	"context"
	"errors"
	"testing"

	"github.com/gustavogitzel/golphin"
	estore "github.com/gustavogitzel/golphin/eventstore"
	"github.com/gustavogitzel/golphin/serialization"
	"github.com/gustavogitzel/golphin/snapshotstore"
)

// --- snapshot mock ---

type mockSnapshotRepository struct {
	latest *snapshotstore.RawAggregateSnapshot
	upTo   *snapshotstore.RawAggregateSnapshot
}

func (r *mockSnapshotRepository) PersistenceMode() snapshotstore.SnapshotPersistenceMode {
	return snapshotstore.AllVersions
}

func (r *mockSnapshotRepository) ValidateSchema(context.Context) error { return nil }

func (r *mockSnapshotRepository) SaveSnapshot(context.Context, snapshotstore.RawAggregateSnapshot) error {
	return nil
}

func (r *mockSnapshotRepository) ReadSnapshot(context.Context, golphin.AggregateKey, golphin.Version) (*snapshotstore.RawAggregateSnapshot, error) {
	return nil, nil
}

func (r *mockSnapshotRepository) ReadLatestSnapshot(context.Context, golphin.AggregateKey) (*snapshotstore.RawAggregateSnapshot, error) {
	return r.latest, nil
}

func (r *mockSnapshotRepository) ReadLatestSnapshotAfterVersion(context.Context, golphin.AggregateKey, golphin.Version) (*snapshotstore.RawAggregateSnapshot, error) {
	return nil, nil
}

func (r *mockSnapshotRepository) ReadLatestSnapshotUpToVersion(context.Context, golphin.AggregateKey, golphin.Version) (*snapshotstore.RawAggregateSnapshot, error) {
	return r.upTo, nil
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

type stubSnapshotSerializer struct{}

func (stubSnapshotSerializer) Serialize(_ context.Context, _ any) (serialization.SerializedData, error) {
	return serialization.SerializedData{}, nil
}

type stubSnapshotDeserializer struct {
	root *testAggregateRoot
}

func (d stubSnapshotDeserializer) Deserialize(_ context.Context, _ serialization.SerializedData, target any) error {
	ptr, ok := target.(**testAggregateRoot)
	if !ok {
		return errors.New("unexpected target type")
	}
	*ptr = d.root
	return nil
}

func permissiveSnapshotAccessControl() snapshotstore.SnapshotStoreAccessControl {
	return snapshotstore.SnapshotStoreAccessControl{
		Read: snapshotstore.SnapshotStoreReadAccessMode{
			Policy:  snapshotstore.SnapshotStoreReadAccessPolicyAlways,
			Rewrite: snapshotstore.SnapshotStoreRewriteAccessMode{Policy: snapshotstore.SnapshotStoreRewriteAccessPolicyNever},
		},
		Write: snapshotstore.SnapshotStoreWriteAccessMode{
			Policy: snapshotstore.SnapshotStoreWriteAccessPolicyAlways,
		},
	}
}

func newSnapshotRegistry(root *testAggregateRoot, version golphin.Version) *snapshotstore.SnapshotStoreRegistry {
	aggregateRegistry, _ := golphin.NewAggregateRegistry(
		golphin.Register("test",
			func(s string) testID { return testID(s) },
		),
	)
	key := golphin.AggregateKey{AggregateType: "test", AggregateID: "order-1"}
	raw := &snapshotstore.RawAggregateSnapshot{
		SnapshotID: key,
		Version:    version,
		Schema:     serialization.SerializedData{Encoding: serialization.BINARY, Provider: serialization.AVRO, SchemaType: "test", SchemaVersion: "1"}.SchemaKey().String(),
		Data:       []byte("snapshot"),
	}
	repo := &mockSnapshotRepository{latest: raw, upTo: raw}

	store, _ := snapshotstore.NewSnapshotStore(snapshotstore.SnapshotStoreConfig{
		ID:                  "snap-1",
		Priority:            0,
		AccessControl:       permissiveSnapshotAccessControl(),
		Repository:          repo,
		Serializer:          stubSnapshotSerializer{},
		Deserializer:        stubSnapshotDeserializer{root: root},
		AggregateRegistry:   aggregateRegistry,
		SupportedAggregates: map[string]struct{}{"test": {}},
	})
	registry, _ := snapshotstore.NewSnapshotStoreRegistry(snapshotstore.SnapshotStoreRegistryConfig{
		AggregateRegistry: aggregateRegistry,
		SnapshotStores:    []*snapshotstore.SnapshotStore{store},
	})
	return registry
}

func newTestRepositoryWithSnapshot(eventStore *estore.EventStoreRegistry, snapshotStore *snapshotstore.SnapshotStoreRegistry) *EventSourcedRepository[testID, testEvent, *testAggregateRoot] {
	repo, _ := NewEventSourcedRepository[testID, testEvent, *testAggregateRoot](
		eventStore,
		snapshotStore,
		func() *testAggregateRoot { return &testAggregateRoot{} },
	)
	return repo
}

// --- tests ---

func TestRepositoryLoadWithSnapshot(t *testing.T) {
	eventStore := newEventStoreRegistry([]streamVersion{
		{version: 3, events: []testEvent{newTestEvent(testID("order-1"), "a")}},
	})
	snapshotRoot := newTestAggregateRoot(testID("order-1"), "snap")
	snapshotStore := newSnapshotRegistry(snapshotRoot, 2)

	repo := newTestRepositoryWithSnapshot(eventStore, snapshotStore)

	instance, err := repo.Load(context.Background(), testID("order-1"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if instance == nil {
		t.Fatal("expected instance")
	}
	if instance.Root.state != "snapa" {
		t.Fatalf("state = %q, want snapa", instance.Root.state)
	}
	if instance.Version != 3 {
		t.Fatalf("version = %d, want 3", instance.Version)
	}
}

func TestRepositoryLoadVersionWithSnapshotExact(t *testing.T) {
	eventStore := newEventStoreRegistry(nil)
	snapshotRoot := newTestAggregateRoot(testID("order-1"), "exact")
	snapshotStore := newSnapshotRegistry(snapshotRoot, 3)

	repo := newTestRepositoryWithSnapshot(eventStore, snapshotStore)

	instance, err := repo.LoadVersion(context.Background(), testID("order-1"), 3)
	if err != nil {
		t.Fatalf("LoadVersion: %v", err)
	}
	if instance == nil {
		t.Fatal("expected instance")
	}
	if instance.Root.state != "exact" {
		t.Fatalf("state = %q, want exact", instance.Root.state)
	}
	if instance.Version != 3 {
		t.Fatalf("version = %d, want 3", instance.Version)
	}
}

func TestRepositoryLoadVersionWithSnapshotBefore(t *testing.T) {
	eventStore := newEventStoreRegistry([]streamVersion{
		{version: 3, events: []testEvent{newTestEvent(testID("order-1"), "after")}},
	})
	snapshotRoot := newTestAggregateRoot(testID("order-1"), "snap")
	snapshotStore := newSnapshotRegistry(snapshotRoot, 2)

	repo := newTestRepositoryWithSnapshot(eventStore, snapshotStore)

	instance, err := repo.LoadVersion(context.Background(), testID("order-1"), 3)
	if err != nil {
		t.Fatalf("LoadVersion: %v", err)
	}
	if instance == nil {
		t.Fatal("expected instance")
	}
	if instance.Root.state != "snapafter" {
		t.Fatalf("state = %q, want snapafter", instance.Root.state)
	}
	if instance.Version != 3 {
		t.Fatalf("version = %d, want 3", instance.Version)
	}
}
