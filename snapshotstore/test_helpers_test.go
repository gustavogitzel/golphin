package snapshotstore

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/serialization"
)

// --- test identity + root ---

type testID string

func (id testID) String() string { return string(id) }

type orderID string

func (id orderID) String() string { return string(id) }

type testRoot struct {
	Value string `json:"value"`
	id    testID
}

func (r testRoot) ID() testID { return r.id }

type orderRoot struct {
	Value string `json:"value"`
	id    orderID
}

func (r orderRoot) ID() orderID { return r.id }

func newTestRoot(id testID, value string) testRoot {
	return testRoot{Value: value, id: id}
}

// --- registry ---

func newTestRegistry() *golphin.AggregateRegistry {
	opts := []golphin.RegistryOption{
		golphin.Register("test",
			func(s string) testID { return testID(s) },
		),
		golphin.Register("order",
			func(s string) orderID { return orderID(s) },
		),
	}
	r, _ := golphin.NewAggregateRegistry(opts...)
	return r
}

// --- serialization (JSON single-object round-trip) ---

type jsonSerializer struct{}

func (jsonSerializer) Serialize(_ context.Context, v any) (serialization.SerializedData, error) {
	data, err := json.Marshal(v)
	if err != nil {
		return serialization.SerializedData{}, err
	}
	return serialization.SerializedData{
		Data:          data,
		Encoding:      serialization.JSON,
		Provider:      serialization.JACKSON,
		SchemaType:    "test",
		SchemaVersion: "1",
	}, nil
}

type jsonDeserializer struct{}

func (jsonDeserializer) Deserialize(_ context.Context, data serialization.SerializedData, target any) error {
	return json.Unmarshal(data.Data, target)
}

// --- repository mock ---

type mockRepository struct {
	mu        sync.Mutex
	snapshots map[string]map[golphin.Version]RawAggregateSnapshot
	mode      SnapshotPersistenceMode
	saveErr   error
	readErr   error
	saves     int
	removes   int
}

func newMockRepository() *mockRepository {
	return &mockRepository{
		snapshots: make(map[string]map[golphin.Version]RawAggregateSnapshot),
		mode:      AllVersions,
	}
}

func (r *mockRepository) PersistenceMode() SnapshotPersistenceMode { return r.mode }

func (r *mockRepository) ValidateSchema(context.Context) error { return nil }

func (r *mockRepository) SaveSnapshot(_ context.Context, raw RawAggregateSnapshot) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.saves++
	if r.saveErr != nil {
		return r.saveErr
	}
	key := raw.SnapshotID.String()
	if r.snapshots[key] == nil {
		r.snapshots[key] = make(map[golphin.Version]RawAggregateSnapshot)
	}
	r.snapshots[key][raw.Version] = raw
	return nil
}

func (r *mockRepository) ReadSnapshot(_ context.Context, id golphin.AggregateKey, version golphin.Version) (*RawAggregateSnapshot, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.readErr != nil {
		return nil, r.readErr
	}
	raw, ok := r.snapshots[id.String()][version]
	if !ok {
		return nil, nil
	}
	return &raw, nil
}

func (r *mockRepository) ReadLatestSnapshot(_ context.Context, id golphin.AggregateKey) (*RawAggregateSnapshot, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.readErr != nil {
		return nil, r.readErr
	}
	version := r.maxVersion(id)
	if version == nil {
		return nil, nil
	}
	raw := r.snapshots[id.String()][*version]
	return &raw, nil
}

func (r *mockRepository) ReadLatestSnapshotAfterVersion(_ context.Context, id golphin.AggregateKey, version golphin.Version) (*RawAggregateSnapshot, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.readErr != nil {
		return nil, r.readErr
	}
	version = r.maxVersionAbove(id, version)
	if version <= golphin.MinVersion {
		return nil, nil
	}
	raw := r.snapshots[id.String()][version]
	return &raw, nil
}

func (r *mockRepository) ReadLatestSnapshotUpToVersion(_ context.Context, id golphin.AggregateKey, version golphin.Version) (*RawAggregateSnapshot, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.readErr != nil {
		return nil, r.readErr
	}
	version = r.maxVersionUpTo(id, version)
	if version <= golphin.MinVersion {
		return nil, nil
	}
	raw := r.snapshots[id.String()][version]
	return &raw, nil
}

func (r *mockRepository) ReadLatestVersion(_ context.Context, id golphin.AggregateKey) (golphin.Version, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.readErr != nil {
		return 0, r.readErr
	}
	v := r.maxVersion(id)
	if v == nil {
		return golphin.MinVersion, nil
	}
	return *v, nil
}

func (r *mockRepository) RemoveSnapshot(_ context.Context, id golphin.AggregateKey, version golphin.Version) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.removes++
	delete(r.snapshots[id.String()], version)
	return nil
}

func (r *mockRepository) RemoveSnapshots(_ context.Context, id golphin.AggregateKey) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.removes++
	delete(r.snapshots, id.String())
	return nil
}

func (r *mockRepository) maxVersion(id golphin.AggregateKey) *golphin.Version {
	var best *golphin.Version
	for v := range r.snapshots[id.String()] {
		version := v
		if best == nil || version > *best {
			best = &version
		}
	}
	return best
}

func (r *mockRepository) maxVersionAbove(id golphin.AggregateKey, version golphin.Version) golphin.Version {
	var best golphin.Version
	for v := range r.snapshots[id.String()] {
		if v > version && v > best {
			best = v
		}
	}
	return best
}

func (r *mockRepository) maxVersionUpTo(id golphin.AggregateKey, version golphin.Version) golphin.Version {
	var best golphin.Version
	for v := range r.snapshots[id.String()] {
		if v <= version && v > best {
			best = v
		}
	}
	return best
}

func (r *mockRepository) savedCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.saves
}

// --- store builders ---

func permissiveAccessControl() SnapshotStoreAccessControl {
	return SnapshotStoreAccessControl{
		Read: SnapshotStoreReadAccessMode{
			Policy:  SnapshotStoreReadAccessPolicyAlways,
			Rewrite: SnapshotStoreRewriteAccessMode{Policy: SnapshotStoreRewriteAccessPolicyNever},
		},
		Write: SnapshotStoreWriteAccessMode{Policy: SnapshotStoreWriteAccessPolicyAlways},
	}
}

func newTestStore(repo *mockRepository, ac SnapshotStoreAccessControl) *SnapshotStore {
	store, _ := NewSnapshotStore(SnapshotStoreConfig{
		ID:                  "store-1",
		Priority:            0,
		AccessControl:       ac,
		Repository:          repo,
		Serializer:          jsonSerializer{},
		Deserializer:        jsonDeserializer{},
		AggregateRegistry:   newTestRegistry(),
		SupportedAggregates: map[string]struct{}{"test": {}},
	})
	return store
}

func testSnapshot(id testID, version golphin.Version, value string) golphin.AggregateSnapshot[testID, testRoot] {
	return golphin.AggregateSnapshot[testID, testRoot]{
		Root:    newTestRoot(id, value),
		Version: version,
		TakenOn: time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC),
	}
}

// Compile-time interface compliance.
var (
	_ golphin.AggregateID           = testID("")
	_ golphin.AggregateRoot[testID] = testRoot{}
	_ SnapshotRepository            = (*mockRepository)(nil)
	_ serialization.Serializer      = jsonSerializer{}
	_ serialization.Deserializer    = jsonDeserializer{}
)
