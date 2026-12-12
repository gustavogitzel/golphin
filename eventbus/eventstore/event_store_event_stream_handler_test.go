package eventstore

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin"
	estore "github.com/gustavogitzel/golphin/eventstore"
	"github.com/gustavogitzel/golphin/serialization"
)

type testID string

func (id testID) String() string { return string(id) }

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
		SchemaType:    "order",
		SchemaVersion: "1",
	}, nil
}

type jsonDeserializer struct{}

func (jsonDeserializer) DeserializeCollection(_ context.Context, data serialization.SerializedData, target any) error {
	return json.Unmarshal(data.Data, target)
}

type mockRepository struct {
	appendErr error
	appends   int
}

func (r *mockRepository) ValidateSchema(context.Context) error { return nil }

func (r *mockRepository) AppendToStream(_ context.Context, _ estore.RawEventStreamVersion) error {
	if r.appendErr != nil {
		return r.appendErr
	}
	r.appends++
	return nil
}

func (r *mockRepository) ReadLatestVersion(_ context.Context, _ golphin.AggregateKey) (golphin.Version, error) {
	return 0, nil
}

func (r *mockRepository) ReadStream(_ context.Context, _ golphin.AggregateKey) ([]estore.RawEventStreamVersion, error) {
	return nil, nil
}

func (r *mockRepository) ReadStreamAfterVersion(_ context.Context, _ golphin.AggregateKey, _ golphin.Version) ([]estore.RawEventStreamVersion, error) {
	return nil, nil
}

func (r *mockRepository) ReadStreamUpToVersion(_ context.Context, _ golphin.AggregateKey, _ golphin.Version) ([]estore.RawEventStreamVersion, error) {
	return nil, nil
}

func (r *mockRepository) ReadStreamRange(_ context.Context, _ golphin.AggregateKey, _ golphin.VersionRange) ([]estore.RawEventStreamVersion, error) {
	return nil, nil
}

func newAggregateRegistry() *golphin.AggregateRegistry {
	r, _ := golphin.NewAggregateRegistry(
		golphin.Register("order",
			func(s string) testID { return testID(s) },
		),
	)
	return r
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

func newRegistry(repo *mockRepository) *estore.EventStoreRegistry {
	aggregateRegistry := newAggregateRegistry()
	store, _ := estore.NewEventStore(estore.EventStoreConfig{
		ID:                  "store-1",
		Priority:            0,
		AccessControl:       permissiveAccessControl(),
		Repository:          repo,
		Serializer:          jsonSerializer{},
		Deserializer:        jsonDeserializer{},
		AggregateRegistry:   aggregateRegistry,
		SupportedAggregates: map[string]struct{}{"order": {}},
	})
	registry, _ := estore.NewEventStoreRegistry(estore.EventStoreRegistryConfig{
		AggregateRegistry: aggregateRegistry,
		EventStores:       []*estore.EventStore{store},
	})
	return registry
}

func newTestEventStreamVersion() golphin.EventStreamVersion[testID, testEvent] {
	return golphin.EventStreamVersion[testID, testEvent]{
		AggregateID: testID("1"),
		Version:     golphin.StartVersion,
		Events:      []testEvent{newTestEvent(testID("1"), "v")},
	}
}

func TestEventStoreEventStreamHandlerAppends(t *testing.T) {
	repo := &mockRepository{}
	handler := NewEventStoreEventStreamHandler[testID, testEvent](newRegistry(repo))

	if err := handler.Handle(context.Background(), newTestEventStreamVersion()); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if repo.appends != 1 {
		t.Fatalf("appends = %d, want 1", repo.appends)
	}
}

func TestEventStoreEventStreamHandlerSwallowsConcurrency(t *testing.T) {
	repo := &mockRepository{
		appendErr: estore.EventStoreOptimisticConcurrencyError{
			StreamID:       golphin.AggregateKey{AggregateType: "order", AggregateID: "1"},
			CurrentVersion: 2,
		},
	}
	handler := NewEventStoreEventStreamHandler[testID, testEvent](newRegistry(repo))

	if err := handler.Handle(context.Background(), newTestEventStreamVersion()); err != nil {
		t.Fatalf("Handle must swallow concurrency error, got %v", err)
	}
}

func TestEventStoreEventStreamHandlerPropagatesError(t *testing.T) {
	repo := &mockRepository{appendErr: errors.New("boom")}
	handler := NewEventStoreEventStreamHandler[testID, testEvent](newRegistry(repo))

	err := handler.Handle(context.Background(), newTestEventStreamVersion())
	if err == nil || err.Error() != "boom" {
		t.Fatalf("expected error to propagate, got %v", err)
	}
}
