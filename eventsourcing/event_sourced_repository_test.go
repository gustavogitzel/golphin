package eventsourcing

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"testing"

	"github.com/gustavogitzel/golphin"
	estore "github.com/gustavogitzel/golphin/eventstore"
	"github.com/gustavogitzel/golphin/serialization"
)

// --- serialization (JSON round-trip) ---

type jsonSerializer struct{}

func (jsonSerializer) SerializeCollection(_ context.Context, values any) (serialization.SerializedData, error) {
	data, err := json.Marshal(values)
	if err != nil {
		return serialization.SerializedData{}, err
	}
	return serialization.SerializedData{
		Data:          data,
		Encoding:      serialization.BINARY,
		Provider:      serialization.AVRO,
		SchemaType:    "test",
		SchemaVersion: "1",
	}, nil
}

type jsonDeserializer struct{}

func (jsonDeserializer) DeserializeCollection(_ context.Context, data serialization.SerializedData, target any) error {
	return json.Unmarshal(data.Data, target)
}

// --- mock repository ---

type mockRepository struct {
	streams map[string][]estore.RawEventStreamVersion
}

func newMockRepository() *mockRepository {
	return &mockRepository{streams: map[string][]estore.RawEventStreamVersion{}}
}

func (r *mockRepository) ValidateSchema(context.Context) error { return nil }

func (r *mockRepository) AppendToStream(_ context.Context, raw estore.RawEventStreamVersion) error {
	key := raw.StreamID.String()
	r.streams[key] = append(r.streams[key], raw)
	return nil
}

func (r *mockRepository) ReadLatestVersion(_ context.Context, key golphin.AggregateKey) (golphin.Version, error) {
	raws := r.streams[key.String()]
	if len(raws) == 0 {
		return golphin.MinVersion, nil
	}
	return raws[len(raws)-1].Version, nil
}

func (r *mockRepository) ReadStream(_ context.Context, key golphin.AggregateKey) ([]estore.RawEventStreamVersion, error) {
	return r.streams[key.String()], nil
}

func (r *mockRepository) ReadStreamAfterVersion(_ context.Context, key golphin.AggregateKey, version golphin.Version) ([]estore.RawEventStreamVersion, error) {
	var out []estore.RawEventStreamVersion
	for _, raw := range r.streams[key.String()] {
		if raw.Version > version {
			out = append(out, raw)
		}
	}
	return out, nil
}

func (r *mockRepository) ReadStreamUpToVersion(_ context.Context, key golphin.AggregateKey, version golphin.Version) ([]estore.RawEventStreamVersion, error) {
	var out []estore.RawEventStreamVersion
	for _, raw := range r.streams[key.String()] {
		if raw.Version <= version {
			out = append(out, raw)
		}
	}
	return out, nil
}

func (r *mockRepository) ReadStreamRange(_ context.Context, key golphin.AggregateKey, rng golphin.VersionRange) ([]estore.RawEventStreamVersion, error) {
	var out []estore.RawEventStreamVersion
	for _, raw := range r.streams[key.String()] {
		if rng.Contains(raw.Version) {
			out = append(out, raw)
		}
	}
	return out, nil
}

// --- registry builder ---

type streamVersion struct {
	version golphin.Version
	events  []testEvent
}

func permissiveAccessControl() estore.EventStoreAccessControl {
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

func newEventStoreRegistry(versions []streamVersion) *estore.EventStoreRegistry {
	aggregateRegistry, _ := golphin.NewAggregateRegistry(
		golphin.Register("test",
			func(s string) testID { return testID(s) },
		),
	)

	serializer := jsonSerializer{}
	repo := newMockRepository()
	key := golphin.AggregateKey{AggregateType: "test", AggregateID: "order-1"}

	sorted := append([]streamVersion(nil), versions...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].version < sorted[j].version })

	for _, sv := range sorted {
		data, _ := serializer.SerializeCollection(context.Background(), sv.events)
		repo.streams[key.String()] = append(repo.streams[key.String()], estore.RawEventStreamVersion{
			StreamID:    key,
			Version:     sv.version,
			Schema:      data.SchemaKey().String(),
			Data:        data.Data,
			TotalEvents: len(sv.events),
		})
	}

	store, _ := estore.NewEventStore(estore.EventStoreConfig{
		ID:                  "store-1",
		Priority:            0,
		AccessControl:       permissiveAccessControl(),
		Repository:          repo,
		Serializer:          serializer,
		Deserializer:        jsonDeserializer{},
		AggregateRegistry:   aggregateRegistry,
		SupportedAggregates: map[string]struct{}{"test": {}},
	})
	registry, _ := estore.NewEventStoreRegistry(estore.EventStoreRegistryConfig{
		AggregateRegistry: aggregateRegistry,
		EventStores:       []*estore.EventStore{store},
	})
	return registry
}

func newTestRepository(registry *estore.EventStoreRegistry) *EventSourcedRepository[testID, testEvent, *testAggregateRoot] {
	repo, _ := NewEventSourcedRepository[testID, testEvent, *testAggregateRoot](
		registry,
		nil,
		func() *testAggregateRoot { return &testAggregateRoot{} },
	)
	return repo
}

func TestNewEventSourcedRepositoryValidation(t *testing.T) {
	t.Run("nil event store", func(t *testing.T) {
		if _, err := NewEventSourcedRepository[testID, testEvent, *testAggregateRoot](
			nil, nil, func() *testAggregateRoot { return &testAggregateRoot{} },
		); err == nil {
			t.Fatal("expected error for nil event store")
		}
	})
	t.Run("nil zero", func(t *testing.T) {
		if _, err := NewEventSourcedRepository[testID, testEvent, *testAggregateRoot](
			newEventStoreRegistry(nil), nil, nil,
		); err == nil {
			t.Fatal("expected error for nil zero")
		}
	})
}

// --- tests ---

func TestRepositoryLoadWithoutEvents(t *testing.T) {
	repo := newTestRepository(newEventStoreRegistry(nil))

	instance, err := repo.Load(context.Background(), testID("order-1"))
	if !errors.Is(err, golphin.ErrAggregateNotFound) {
		t.Fatalf("Load: got %v, want ErrAggregateNotFound", err)
	}
	if instance != nil {
		t.Fatalf("expected nil instance, got %+v", instance)
	}
}

func TestRepositoryLoadReplaysEvents(t *testing.T) {
	versions := []streamVersion{
		{version: 1, events: []testEvent{newTestEvent(testID("order-1"), "a")}},
		{version: 2, events: []testEvent{newTestEvent(testID("order-1"), "b")}},
		{version: 3, events: []testEvent{newTestEvent(testID("order-1"), "c")}},
	}
	repo := newTestRepository(newEventStoreRegistry(versions))

	instance, err := repo.Load(context.Background(), testID("order-1"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if instance == nil {
		t.Fatal("expected instance")
	}
	if instance.Root.state != "abc" {
		t.Fatalf("state = %q, want abc", instance.Root.state)
	}
	if instance.Version != 3 {
		t.Fatalf("version = %d, want 3", instance.Version)
	}
	if instance.LoadedEventStream.TotalEvents() != 3 {
		t.Fatalf("loaded events = %d, want 3", instance.LoadedEventStream.TotalEvents())
	}
}

func TestRepositoryLoadReplaysEventsWithinFirstVersion(t *testing.T) {
	versions := []streamVersion{
		{version: 1, events: []testEvent{
			newTestEvent(testID("order-1"), "a"),
			newTestEvent(testID("order-1"), "b"),
		}},
	}
	repo := newTestRepository(newEventStoreRegistry(versions))

	instance, err := repo.Load(context.Background(), testID("order-1"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if instance.Root.state != "ab" {
		t.Fatalf("state = %q, want ab", instance.Root.state)
	}
	if instance.Version != 1 {
		t.Fatalf("version = %d, want 1", instance.Version)
	}
}

func TestRepositoryLoadVersion(t *testing.T) {
	versions := []streamVersion{
		{version: 1, events: []testEvent{newTestEvent(testID("order-1"), "a")}},
		{version: 2, events: []testEvent{newTestEvent(testID("order-1"), "b")}},
		{version: 3, events: []testEvent{newTestEvent(testID("order-1"), "c")}},
	}
	repo := newTestRepository(newEventStoreRegistry(versions))

	instance, err := repo.LoadVersion(context.Background(), testID("order-1"), 2)
	if err != nil {
		t.Fatalf("LoadVersion: %v", err)
	}
	if instance == nil {
		t.Fatal("expected instance")
	}
	if instance.Root.state != "ab" {
		t.Fatalf("state = %q, want ab", instance.Root.state)
	}
	if instance.Version != 2 {
		t.Fatalf("version = %d, want 2", instance.Version)
	}
}

func TestRepositoryLoadVersionMissing(t *testing.T) {
	versions := []streamVersion{
		{version: 1, events: []testEvent{newTestEvent(testID("order-1"), "a")}},
	}
	repo := newTestRepository(newEventStoreRegistry(versions))

	instance, err := repo.LoadVersion(context.Background(), testID("order-1"), 3)
	if !errors.Is(err, golphin.ErrAggregateNotFound) {
		t.Fatalf("LoadVersion: got %v, want ErrAggregateNotFound", err)
	}
	if instance != nil {
		t.Fatalf("expected nil instance for missing version, got %+v", instance)
	}
}

func TestRepositoryLoadVersionMinVersion(t *testing.T) {
	repo := newTestRepository(newEventStoreRegistry(nil))

	instance, err := repo.LoadVersion(context.Background(), testID("order-1"), golphin.MinVersion)
	if !errors.Is(err, golphin.ErrAggregateNotFound) {
		t.Fatalf("LoadVersion: got %v, want ErrAggregateNotFound", err)
	}
	if instance != nil {
		t.Fatalf("expected nil instance for MIN_VERSION, got %+v", instance)
	}
}
