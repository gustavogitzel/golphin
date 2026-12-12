package snapshotter

import (
	"context"

	"github.com/gustavogitzel/golphin"
	estore "github.com/gustavogitzel/golphin/eventstore"
	"github.com/gustavogitzel/golphin/serialization"
	"github.com/gustavogitzel/golphin/snapshotstore"
)

// --- test identity ---

type testID string

func (id testID) String() string { return string(id) }

type testRoot struct {
	id string
}

func (r testRoot) ID() testID { return testID(r.id) }

var _ golphin.AggregateRoot[testID] = testRoot{}

// --- event store mocks ---

type mockEventRepository struct {
	latestVersion golphin.Version
	readErr       error
}

func (r *mockEventRepository) ValidateSchema(context.Context) error { return nil }

func (r *mockEventRepository) AppendToStream(context.Context, estore.RawEventStreamVersion) error {
	return nil
}

func (r *mockEventRepository) ReadLatestVersion(context.Context, golphin.AggregateKey) (golphin.Version, error) {
	return r.latestVersion, r.readErr
}

func (r *mockEventRepository) ReadStream(context.Context, golphin.AggregateKey) ([]estore.RawEventStreamVersion, error) {
	return nil, nil
}

func (r *mockEventRepository) ReadStreamAfterVersion(context.Context, golphin.AggregateKey, golphin.Version) ([]estore.RawEventStreamVersion, error) {
	return nil, nil
}

func (r *mockEventRepository) ReadStreamUpToVersion(context.Context, golphin.AggregateKey, golphin.Version) ([]estore.RawEventStreamVersion, error) {
	return nil, nil
}

func (r *mockEventRepository) ReadStreamRange(context.Context, golphin.AggregateKey, golphin.VersionRange) ([]estore.RawEventStreamVersion, error) {
	return nil, nil
}

// --- snapshot store mocks ---

type mockSnapshotRepository struct {
	latestVersion golphin.Version
	saved         []snapshotstore.RawAggregateSnapshot
	saveErr       error
	readErr       error
}

func (r *mockSnapshotRepository) PersistenceMode() snapshotstore.SnapshotPersistenceMode {
	return snapshotstore.AllVersions
}

func (r *mockSnapshotRepository) ValidateSchema(context.Context) error { return nil }

func (r *mockSnapshotRepository) SaveSnapshot(_ context.Context, s snapshotstore.RawAggregateSnapshot) error {
	if r.saveErr != nil {
		return r.saveErr
	}
	r.saved = append(r.saved, s)
	return nil
}

func (r *mockSnapshotRepository) ReadSnapshot(context.Context, golphin.AggregateKey, golphin.Version) (*snapshotstore.RawAggregateSnapshot, error) {
	return nil, nil
}

func (r *mockSnapshotRepository) ReadLatestSnapshot(context.Context, golphin.AggregateKey) (*snapshotstore.RawAggregateSnapshot, error) {
	return nil, nil
}

func (r *mockSnapshotRepository) ReadLatestSnapshotAfterVersion(context.Context, golphin.AggregateKey, golphin.Version) (*snapshotstore.RawAggregateSnapshot, error) {
	return nil, nil
}

func (r *mockSnapshotRepository) ReadLatestSnapshotUpToVersion(context.Context, golphin.AggregateKey, golphin.Version) (*snapshotstore.RawAggregateSnapshot, error) {
	return nil, nil
}

func (r *mockSnapshotRepository) ReadLatestVersion(context.Context, golphin.AggregateKey) (golphin.Version, error) {
	return r.latestVersion, r.readErr
}

func (r *mockSnapshotRepository) RemoveSnapshot(context.Context, golphin.AggregateKey, golphin.Version) error {
	return nil
}

func (r *mockSnapshotRepository) RemoveSnapshots(context.Context, golphin.AggregateKey) error {
	return nil
}

// --- serialization stubs ---

type testSerializer struct{}

func (testSerializer) Serialize(_ context.Context, _ any) (serialization.SerializedData, error) {
	return serialization.SerializedData{
		Data:          []byte("snapshot"),
		Encoding:      serialization.BINARY,
		Provider:      serialization.AVRO,
		SchemaType:    "test",
		SchemaVersion: "1",
	}, nil
}

type testDeserializer struct{}

func (testDeserializer) Deserialize(_ context.Context, _ serialization.SerializedData, _ any) error {
	return nil
}

type testCollectionSerializer struct{}

func (testCollectionSerializer) SerializeCollection(_ context.Context, _ any) (serialization.SerializedData, error) {
	return serialization.SerializedData{
		Data:          []byte("stream"),
		Encoding:      serialization.BINARY,
		Provider:      serialization.AVRO,
		SchemaType:    "test",
		SchemaVersion: "1",
	}, nil
}

type testCollectionDeserializer struct{}

func (testCollectionDeserializer) DeserializeCollection(_ context.Context, _ serialization.SerializedData, _ any) error {
	return nil
}

// --- aggregate repository mock ---

type mockAggregateRepository struct {
	instance golphin.AggregateInstance[testID, testRoot]
	loadErr  error
}

func (r *mockAggregateRepository) Load(_ context.Context, _ testID) (golphin.AggregateInstance[testID, testRoot], error) {
	return r.instance, r.loadErr
}

func (r *mockAggregateRepository) LoadVersion(_ context.Context, _ testID, _ golphin.Version) (golphin.AggregateInstance[testID, testRoot], error) {
	return r.instance, r.loadErr
}

// --- access control ---

func permissiveEventAccessControl() estore.EventStoreAccessControl {
	return estore.EventStoreAccessControl{
		Read: estore.EventStoreReadAccessMode{
			Policy:  estore.EventStoreReadAccessPolicyAlways,
			Rewrite: estore.EventStoreRewriteAccessMode{Policy: estore.EventStoreRewriteAccessPolicyNever},
		},
		Write: estore.EventStoreWriteAccessMode{
			Policy: estore.EventStoreWriteAccessPolicyAlways,
			Constraints: estore.EventStoreWriteConstraints{
				MaxEventStreamSize:               1<<63 - 1,
				MaxEventStreamVersionSize:        1<<31 - 1,
				MaxEventStreamVersionSizeInBytes: 1<<31 - 1,
			},
		},
	}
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

// --- builders ---

func newAggregateRegistry() *golphin.AggregateRegistry {
	registry, _ := golphin.NewAggregateRegistry(
		golphin.Register("test",
			func(s string) testID { return testID(s) },
		),
	)
	return registry
}

func newEventStoreRegistry(aggregateRegistry *golphin.AggregateRegistry, repo *mockEventRepository) *estore.EventStoreRegistry {
	store, _ := estore.NewEventStore(estore.EventStoreConfig{
		ID:                  "store-1",
		Priority:            0,
		AccessControl:       permissiveEventAccessControl(),
		Repository:          repo,
		Serializer:          testCollectionSerializer{},
		Deserializer:        testCollectionDeserializer{},
		AggregateRegistry:   aggregateRegistry,
		SupportedAggregates: map[string]struct{}{"test": {}},
	})
	registry, _ := estore.NewEventStoreRegistry(estore.EventStoreRegistryConfig{
		AggregateRegistry: aggregateRegistry,
		EventStores:       []*estore.EventStore{store},
	})
	return registry
}

func newSnapshotStoreRegistry(aggregateRegistry *golphin.AggregateRegistry, repo *mockSnapshotRepository) *snapshotstore.SnapshotStoreRegistry {
	store, _ := snapshotstore.NewSnapshotStore(snapshotstore.SnapshotStoreConfig{
		ID:                  "snap-1",
		Priority:            0,
		AccessControl:       permissiveSnapshotAccessControl(),
		Repository:          repo,
		Serializer:          testSerializer{},
		Deserializer:        testDeserializer{},
		AggregateRegistry:   aggregateRegistry,
		SupportedAggregates: map[string]struct{}{"test": {}},
	})
	registry, _ := snapshotstore.NewSnapshotStoreRegistry(snapshotstore.SnapshotStoreRegistryConfig{
		AggregateRegistry: aggregateRegistry,
		SnapshotStores:    []*snapshotstore.SnapshotStore{store},
	})
	return registry
}

type snapshotterHarness struct {
	snapshotter   *Snapshotter
	eventRepo     *mockEventRepository
	snapshotRepo  *mockSnapshotRepository
	aggregateRepo *mockAggregateRepository
}

func newSnapshotterHarness(streamVersion, snapshotVersion golphin.Version, threshold int, instance golphin.AggregateInstance[testID, testRoot]) *snapshotterHarness {
	aggregateRegistry := newAggregateRegistry()

	eventRepo := &mockEventRepository{latestVersion: streamVersion}
	eventStore := newEventStoreRegistry(aggregateRegistry, eventRepo)

	snapshotRepo := &mockSnapshotRepository{latestVersion: snapshotVersion}
	snapshotStore := newSnapshotStoreRegistry(aggregateRegistry, snapshotRepo)

	aggregateRepo := &mockAggregateRepository{instance: instance}
	th, _ := NewThreshold[testID, testRoot]("test", aggregateRepo, threshold)
	s, _ := NewSnapshotter(SnapshotterConfig{
		EventStoreRegistry:    eventStore,
		SnapshotStoreRegistry: snapshotStore,
		AggregateRegistry:     aggregateRegistry,
		Thresholds:            []Threshold{th},
	})

	return &snapshotterHarness{
		snapshotter:   s,
		eventRepo:     eventRepo,
		snapshotRepo:  snapshotRepo,
		aggregateRepo: aggregateRepo,
	}
}
