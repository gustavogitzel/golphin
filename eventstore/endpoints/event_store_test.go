package endpoints

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventstore"
	"github.com/gustavogitzel/golphin/serialization"
)

// --- test domain ---

type orderID string

func (id orderID) String() string { return string(id) }

type orderEvent struct {
	OrderID string `json:"orderId"`
	Kind    string `json:"kind"`
	Amount  int    `json:"amount"`
	when    time.Time
}

func (e orderEvent) AggregateID() golphin.AggregateID { return orderID(e.OrderID) }
func (e orderEvent) EventID() golphin.EventID         { return "evt" }
func (e orderEvent) OccurredOn() time.Time            { return e.when }
func (e orderEvent) Metadata() map[string]string      { return nil }

func newOrderRegistry() *golphin.AggregateRegistry {
	r, _ := golphin.NewAggregateRegistry(
		golphin.Register("order",
			func(s string) orderID { return orderID(s) },
		),
	)
	return r
}

// --- in-memory event stream repository ---

type memEventRepo struct {
	streams map[golphin.AggregateKey][]eventstore.RawEventStreamVersion
}

func newMemEventRepo() *memEventRepo {
	return &memEventRepo{streams: map[golphin.AggregateKey][]eventstore.RawEventStreamVersion{}}
}

func (r *memEventRepo) ValidateSchema(context.Context) error { return nil }
func (r *memEventRepo) AppendToStream(_ context.Context, esv eventstore.RawEventStreamVersion) error {
	r.streams[esv.StreamID] = append(r.streams[esv.StreamID], esv)
	return nil
}
func (r *memEventRepo) ReadLatestVersion(_ context.Context, id golphin.AggregateKey) (golphin.Version, error) {
	all := r.streams[id]
	if len(all) == 0 {
		return golphin.MinVersion, nil
	}
	return all[len(all)-1].Version, nil
}
func (r *memEventRepo) ReadStream(_ context.Context, id golphin.AggregateKey) ([]eventstore.RawEventStreamVersion, error) {
	return r.streams[id], nil
}
func (r *memEventRepo) ReadStreamAfterVersion(_ context.Context, id golphin.AggregateKey, v golphin.Version) ([]eventstore.RawEventStreamVersion, error) {
	var out []eventstore.RawEventStreamVersion
	for _, esv := range r.streams[id] {
		if esv.Version > v {
			out = append(out, esv)
		}
	}
	return out, nil
}
func (r *memEventRepo) ReadStreamUpToVersion(_ context.Context, id golphin.AggregateKey, v golphin.Version) ([]eventstore.RawEventStreamVersion, error) {
	var out []eventstore.RawEventStreamVersion
	for _, esv := range r.streams[id] {
		if esv.Version <= v {
			out = append(out, esv)
		}
	}
	return out, nil
}
func (r *memEventRepo) ReadStreamRange(_ context.Context, id golphin.AggregateKey, rg golphin.VersionRange) ([]eventstore.RawEventStreamVersion, error) {
	var out []eventstore.RawEventStreamVersion
	for _, esv := range r.streams[id] {
		if rg.Contains(esv.Version) {
			out = append(out, esv)
		}
	}
	return out, nil
}

// --- fixture builders ---

func buildEventStore(t *testing.T) (*eventstore.EventStoreRegistry, *eventstore.EventStore) {
	t.Helper()
	agg := newOrderRegistry()
	store, err := eventstore.NewEventStore(eventstore.EventStoreConfig{
		ID:                  "order-pg",
		AccessControl:       permissiveEventAccess(),
		Repository:          newMemEventRepo(),
		Serializer:          testCollectionSerializer{},
		Deserializer:        testCollectionDeserializer{},
		AggregateRegistry:   agg,
		SupportedAggregates: map[string]struct{}{"order": {}},
	})
	if err != nil {
		t.Fatalf("NewEventStore: %v", err)
	}
	registry, err := eventstore.NewEventStoreRegistry(eventstore.EventStoreRegistryConfig{
		AggregateRegistry: agg,
		EventStores:       []*eventstore.EventStore{store},
	})
	if err != nil {
		t.Fatalf("NewEventStoreRegistry: %v", err)
	}
	return registry, store
}

// --- test JSON collection serialization ---

type testCollectionSerializer struct{}

func (testCollectionSerializer) SerializeCollection(_ context.Context, values any) (serialization.SerializedData, error) {
	data, err := json.Marshal(values)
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

type testCollectionDeserializer struct{}

func (testCollectionDeserializer) DeserializeCollection(_ context.Context, data serialization.SerializedData, target any) error {
	return json.Unmarshal(data.Data, target)
}

func permissiveEventAccess() eventstore.EventStoreAccessControl {
	return eventstore.EventStoreAccessControl{
		Read: eventstore.EventStoreReadAccessMode{Policy: eventstore.EventStoreReadAccessPolicyAlways},
		Write: eventstore.EventStoreWriteAccessMode{
			Policy:      eventstore.EventStoreWriteAccessPolicyAlways,
			Constraints: eventstore.EventStoreWriteConstraints{MaxEventStreamSize: 1<<63 - 1, MaxEventStreamVersionSize: 1<<31 - 1, MaxEventStreamVersionSizeInBytes: 1<<31 - 1},
		},
	}
}

// --- helpers ---

func doGet(t *testing.T, mux *http.ServeMux, path string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, path, nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	return rec
}

func mustMetadata(t *testing.T, r *golphin.AggregateRegistry, name string) golphin.AggregateMetadata {
	t.Helper()
	m, err := r.FindByName(name)
	if err != nil {
		t.Fatalf("FindByName: %v", err)
	}
	return m
}

// --- event store endpoints tests ---

func TestEventStoreEndpointsLoadEventStream(t *testing.T) {
	registry, store := buildEventStore(t)
	mux := http.NewServeMux()

	ep, err := NewEventStoreEndpoints[orderID, orderEvent](EventStoreEndpointsConfig[orderID, orderEvent]{
		BasePath: "/orders",
		Metadata: mustMetadata(t, newOrderRegistry(), "order"),
		Registry: registry,
	})
	if err != nil {
		t.Fatalf("NewEventStoreEndpoints: %v", err)
	}
	ep.Register(mux)

	esv := golphin.EventStreamVersion[orderID, orderEvent]{
		AggregateID: orderID("o1"),
		Version:     1,
		Events:      []orderEvent{{OrderID: "o1", Kind: "created", Amount: 10, when: time.Now()}},
	}
	if err := eventstore.AppendToStream[orderID, orderEvent](context.Background(), store, esv); err != nil {
		t.Fatalf("AppendToStream: %v", err)
	}

	rec := doGet(t, mux, "/orders/o1/events")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get(AggregateVersionHeader); got != "1" {
		t.Errorf("version header = %q, want 1", got)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("content-type = %q, want application/json", ct)
	}
	if !strings.Contains(rec.Body.String(), `"orderId":"o1"`) {
		t.Errorf("body %q does not contain the event", rec.Body.String())
	}
}

func TestEventStoreEndpointsNotFound(t *testing.T) {
	registry, _ := buildEventStore(t)
	mux := http.NewServeMux()
	ep, err := NewEventStoreEndpoints[orderID, orderEvent](EventStoreEndpointsConfig[orderID, orderEvent]{
		BasePath: "/orders",
		Metadata: mustMetadata(t, newOrderRegistry(), "order"),
		Registry: registry,
	})
	if err != nil {
		t.Fatalf("NewEventStoreEndpoints: %v", err)
	}
	ep.Register(mux)

	rec := doGet(t, mux, "/orders/missing/events")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", rec.Code)
	}
}

func TestEventStoreEndpointsVersionMismatch(t *testing.T) {
	registry, store := buildEventStore(t)
	mux := http.NewServeMux()
	ep, _ := NewEventStoreEndpoints[orderID, orderEvent](EventStoreEndpointsConfig[orderID, orderEvent]{
		BasePath: "/orders",
		Metadata: mustMetadata(t, newOrderRegistry(), "order"),
		Registry: registry,
	})
	ep.Register(mux)

	esv := golphin.EventStreamVersion[orderID, orderEvent]{
		AggregateID: orderID("o1"),
		Version:     1,
		Events:      []orderEvent{{OrderID: "o1", Kind: "created", Amount: 10, when: time.Now()}},
	}
	if err := eventstore.AppendToStream[orderID, orderEvent](context.Background(), store, esv); err != nil {
		t.Fatalf("AppendToStream: %v", err)
	}

	rec := doGet(t, mux, "/orders/o1/events?version=5")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404 for version mismatch", rec.Code)
	}
}

func TestEventStoreEndpointsInvalidVersion(t *testing.T) {
	registry, _ := buildEventStore(t)
	mux := http.NewServeMux()
	ep, _ := NewEventStoreEndpoints[orderID, orderEvent](EventStoreEndpointsConfig[orderID, orderEvent]{
		BasePath: "/orders",
		Metadata: mustMetadata(t, newOrderRegistry(), "order"),
		Registry: registry,
	})
	ep.Register(mux)

	rec := doGet(t, mux, "/orders/o1/events?version=not-a-number")
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rec.Code)
	}
}

func TestEventStoreEndpointsValidation(t *testing.T) {
	_, err := NewEventStoreEndpoints[orderID, orderEvent](EventStoreEndpointsConfig[orderID, orderEvent]{})
	if err == nil {
		t.Fatal("NewEventStoreEndpoints with empty config returned nil error")
	}
}
