package eventstore

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/serialization"
)

// --- test identity + events ---

type testID string

func (id testID) String() string { return string(id) }

type orderID string

func (id orderID) String() string { return string(id) }

type testEvent struct {
	Value      string `json:"value"`
	aggID      testID
	occurredOn time.Time
}

func (e testEvent) AggregateID() golphin.AggregateID { return e.aggID }
func (e testEvent) EventID() golphin.EventID         { return "evt" }
func (e testEvent) OccurredOn() time.Time            { return e.occurredOn }
func (e testEvent) Metadata() map[string]string      { return nil }

func newTestEvent(id testID, value string) testEvent {
	return testEvent{Value: value, aggID: id, occurredOn: time.Now()}
}

// --- registry ---

func newTestRegistry() *golphin.AggregateRegistry {
	return newRegistryWith("test")
}

func newRegistryWith(names ...string) *golphin.AggregateRegistry {
	opts := make([]golphin.RegistryOption, 0, len(names))
	for _, name := range names {
		switch name {
		case "order":
			opts = append(opts, golphin.Register("order",
				func(s string) orderID { return orderID(s) },
			))
		default:
			opts = append(opts, golphin.Register(name,
				func(s string) testID { return testID(s) },
			))
		}
	}
	r, _ := golphin.NewAggregateRegistry(opts...)
	return r
}

// --- serialization mocks (JSON round-trip) ---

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

// --- repository mock ---

type mockRepository struct {
	mu        sync.Mutex
	appends   []RawEventStreamVersion
	streams   map[string][]RawEventStreamVersion
	latest    map[string]golphin.Version
	appendErr error
	readErr   error
}

func newMockRepository() *mockRepository {
	return &mockRepository{
		streams: make(map[string][]RawEventStreamVersion),
		latest:  make(map[string]golphin.Version),
	}
}

func (r *mockRepository) ValidateSchema(context.Context) error { return nil }

func (r *mockRepository) AppendToStream(_ context.Context, esv RawEventStreamVersion) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.appendErr != nil {
		return r.appendErr
	}
	r.appends = append(r.appends, esv)
	key := esv.StreamID.String()
	r.streams[key] = append(r.streams[key], esv)
	r.latest[key] = esv.Version
	return nil
}

func (r *mockRepository) ReadLatestVersion(_ context.Context, streamID golphin.AggregateKey) (golphin.Version, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.readErr != nil {
		return 0, r.readErr
	}
	return r.latest[streamID.String()], nil
}

func (r *mockRepository) ReadStream(_ context.Context, streamID golphin.AggregateKey) ([]RawEventStreamVersion, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.readErr != nil {
		return nil, r.readErr
	}
	return r.streams[streamID.String()], nil
}

func (r *mockRepository) ReadStreamAfterVersion(_ context.Context, streamID golphin.AggregateKey, version golphin.Version) ([]RawEventStreamVersion, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.readErr != nil {
		return nil, r.readErr
	}
	var out []RawEventStreamVersion
	for _, esv := range r.streams[streamID.String()] {
		if esv.Version > version {
			out = append(out, esv)
		}
	}
	return out, nil
}

func (r *mockRepository) ReadStreamUpToVersion(_ context.Context, streamID golphin.AggregateKey, version golphin.Version) ([]RawEventStreamVersion, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.readErr != nil {
		return nil, r.readErr
	}
	var out []RawEventStreamVersion
	for _, esv := range r.streams[streamID.String()] {
		if esv.Version <= version {
			out = append(out, esv)
		}
	}
	return out, nil
}

func (r *mockRepository) ReadStreamRange(_ context.Context, streamID golphin.AggregateKey, rng golphin.VersionRange) ([]RawEventStreamVersion, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.readErr != nil {
		return nil, r.readErr
	}
	var out []RawEventStreamVersion
	for _, esv := range r.streams[streamID.String()] {
		if rng.Contains(esv.Version) {
			out = append(out, esv)
		}
	}
	return out, nil
}

func (r *mockRepository) appendedCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.appends)
}

// --- store builders ---

func permissiveAccessControl() EventStoreAccessControl {
	return EventStoreAccessControl{
		Read: EventStoreReadAccessMode{
			Policy:  EventStoreReadAccessPolicyAlways,
			Rewrite: EventStoreRewriteAccessMode{Policy: EventStoreRewriteAccessPolicyNever},
		},
		Write: EventStoreWriteAccessMode{
			Policy:      EventStoreWriteAccessPolicyAlways,
			Constraints: unlimitedWriteConstraints(),
		},
	}
}

func newTestStore(repo *mockRepository, ac EventStoreAccessControl) *EventStore {
	store, _ := NewEventStore(EventStoreConfig{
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

// Compile-time interface compliance.
var (
	_ golphin.AggregateID                  = testID("")
	_ golphin.Event                        = testEvent{}
	_ EventStreamRepository                = (*mockRepository)(nil)
	_ serialization.CollectionSerializer   = jsonSerializer{}
	_ serialization.CollectionDeserializer = jsonDeserializer{}
)
