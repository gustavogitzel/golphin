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
	"github.com/gustavogitzel/golphin/serialization"
	"github.com/gustavogitzel/golphin/snapshotstore"
)

// --- test domain ---

type orderID string

func (id orderID) String() string { return string(id) }

type orderRoot struct {
	OrderID string `json:"orderId"`
	Status  string `json:"status"`
}

func (r orderRoot) ID() orderID { return orderID(r.OrderID) }

func newOrderRegistry() *golphin.AggregateRegistry {
	r, _ := golphin.NewAggregateRegistry(
		golphin.Register("order",
			func(s string) orderID { return orderID(s) },
		),
	)
	return r
}

type orderEvent struct {
	OrderID string
	Kind    string
	Amount  int
}

func (e orderEvent) AggregateID() golphin.AggregateID { return orderID(e.OrderID) }
func (e orderEvent) EventID() golphin.EventID         { return "evt" }
func (e orderEvent) EventType() string                { return "order_" + e.Kind }
func (e orderEvent) OccurredOn() time.Time            { return time.Time{} }
func (e orderEvent) Metadata() map[string]string      { return nil }

// --- in-memory snapshot repository ---

type memSnapshotRepo struct {
	snapshots map[golphin.AggregateKey]map[golphin.Version]snapshotstore.RawAggregateSnapshot
}

func newMemSnapshotRepo() *memSnapshotRepo {
	return &memSnapshotRepo{snapshots: map[golphin.AggregateKey]map[golphin.Version]snapshotstore.RawAggregateSnapshot{}}
}

func (r *memSnapshotRepo) PersistenceMode() snapshotstore.SnapshotPersistenceMode {
	return snapshotstore.AllVersions
}
func (r *memSnapshotRepo) ValidateSchema(context.Context) error { return nil }
func (r *memSnapshotRepo) SaveSnapshot(_ context.Context, s snapshotstore.RawAggregateSnapshot) error {
	if r.snapshots[s.SnapshotID] == nil {
		r.snapshots[s.SnapshotID] = map[golphin.Version]snapshotstore.RawAggregateSnapshot{}
	}
	r.snapshots[s.SnapshotID][s.Version] = s
	return nil
}
func (r *memSnapshotRepo) ReadSnapshot(_ context.Context, id golphin.AggregateKey, v golphin.Version) (*snapshotstore.RawAggregateSnapshot, error) {
	if s, ok := r.snapshots[id][v]; ok {
		return &s, nil
	}
	return nil, nil
}
func (r *memSnapshotRepo) ReadLatestSnapshot(_ context.Context, id golphin.AggregateKey) (*snapshotstore.RawAggregateSnapshot, error) {
	var latest *snapshotstore.RawAggregateSnapshot
	for _, s := range r.snapshots[id] {
		if latest == nil || s.Version > latest.Version {
			copy := s
			latest = &copy
		}
	}
	return latest, nil
}
func (r *memSnapshotRepo) ReadLatestSnapshotAfterVersion(_ context.Context, id golphin.AggregateKey, v golphin.Version) (*snapshotstore.RawAggregateSnapshot, error) {
	var latest *snapshotstore.RawAggregateSnapshot
	for _, s := range r.snapshots[id] {
		if s.Version > v && (latest == nil || s.Version > latest.Version) {
			copy := s
			latest = &copy
		}
	}
	return latest, nil
}
func (r *memSnapshotRepo) ReadLatestSnapshotUpToVersion(_ context.Context, id golphin.AggregateKey, v golphin.Version) (*snapshotstore.RawAggregateSnapshot, error) {
	var latest *snapshotstore.RawAggregateSnapshot
	for _, s := range r.snapshots[id] {
		if s.Version <= v && (latest == nil || s.Version > latest.Version) {
			copy := s
			latest = &copy
		}
	}
	return latest, nil
}
func (r *memSnapshotRepo) ReadLatestVersion(_ context.Context, id golphin.AggregateKey) (golphin.Version, error) {
	var latest golphin.Version
	for v := range r.snapshots[id] {
		if v > latest {
			latest = v
		}
	}
	return latest, nil
}
func (r *memSnapshotRepo) RemoveSnapshot(_ context.Context, id golphin.AggregateKey, v golphin.Version) error {
	delete(r.snapshots[id], v)
	return nil
}
func (r *memSnapshotRepo) RemoveSnapshots(_ context.Context, id golphin.AggregateKey) error {
	delete(r.snapshots, id)
	return nil
}

// --- fixture builders ---

func buildSnapshotStore(t *testing.T) (*snapshotstore.SnapshotStoreRegistry, *snapshotstore.SnapshotStore) {
	t.Helper()
	agg := newOrderRegistry()
	store, err := snapshotstore.NewSnapshotStore(snapshotstore.SnapshotStoreConfig{
		ID:                  "order-snap",
		AccessControl:       permissiveSnapshotAccess(),
		Repository:          newMemSnapshotRepo(),
		Serializer:          testSerializer{},
		Deserializer:        testDeserializer{},
		AggregateRegistry:   agg,
		SupportedAggregates: map[string]struct{}{"order": {}},
	})
	if err != nil {
		t.Fatalf("NewSnapshotStore: %v", err)
	}
	registry, err := snapshotstore.NewSnapshotStoreRegistry(snapshotstore.SnapshotStoreRegistryConfig{
		AggregateRegistry: agg,
		SnapshotStores:    []*snapshotstore.SnapshotStore{store},
	})
	if err != nil {
		t.Fatalf("NewSnapshotStoreRegistry: %v", err)
	}
	return registry, store
}

// --- test JSON serialization ---

type testSerializer struct{}

func (testSerializer) Serialize(_ context.Context, v any) (serialization.SerializedData, error) {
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

type testDeserializer struct{}

func (testDeserializer) Deserialize(_ context.Context, data serialization.SerializedData, target any) error {
	return json.Unmarshal(data.Data, target)
}

func permissiveSnapshotAccess() snapshotstore.SnapshotStoreAccessControl {
	return snapshotstore.SnapshotStoreAccessControl{
		Read:  snapshotstore.SnapshotStoreReadAccessMode{Policy: snapshotstore.SnapshotStoreReadAccessPolicyAlways},
		Write: snapshotstore.SnapshotStoreWriteAccessMode{Policy: snapshotstore.SnapshotStoreWriteAccessPolicyAlways},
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

// --- snapshot store endpoints tests ---

func TestSnapshotStoreEndpointsFindLatest(t *testing.T) {
	registry, store := buildSnapshotStore(t)
	mux := http.NewServeMux()
	ep, err := NewSnapshotStoreEndpoints[orderID, orderRoot](SnapshotStoreEndpointsConfig[orderID, orderRoot]{
		BasePath: "/orders",
		Metadata: mustMetadata(t, newOrderRegistry(), "order"),
		Registry: registry,
	})
	if err != nil {
		t.Fatalf("NewSnapshotStoreEndpoints: %v", err)
	}
	ep.Register(mux)

	snap := golphin.AggregateSnapshot[orderID, orderRoot]{
		Root:    orderRoot{OrderID: "o1", Status: "created"},
		Version: 2,
		TakenOn: time.Now(),
	}
	if err := snapshotstore.SaveSnapshot[orderID, orderRoot](context.Background(), store, snap); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}

	rec := doGet(t, mux, "/orders/o1/snapshot")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get(AggregateVersionHeader); got != "2" {
		t.Errorf("version header = %q, want 2", got)
	}
	if !strings.Contains(rec.Body.String(), `"status":"created"`) {
		t.Errorf("body %q does not contain the snapshot", rec.Body.String())
	}
}

func TestSnapshotStoreEndpointsNotFound(t *testing.T) {
	registry, _ := buildSnapshotStore(t)
	mux := http.NewServeMux()
	ep, _ := NewSnapshotStoreEndpoints[orderID, orderRoot](SnapshotStoreEndpointsConfig[orderID, orderRoot]{
		BasePath: "/orders",
		Metadata: mustMetadata(t, newOrderRegistry(), "order"),
		Registry: registry,
	})
	ep.Register(mux)

	rec := doGet(t, mux, "/orders/missing/snapshot")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", rec.Code)
	}
}

func TestSnapshotStoreEndpointsInvalidVersion(t *testing.T) {
	registry, _ := buildSnapshotStore(t)
	mux := http.NewServeMux()
	ep, _ := NewSnapshotStoreEndpoints[orderID, orderRoot](SnapshotStoreEndpointsConfig[orderID, orderRoot]{
		BasePath: "/orders",
		Metadata: mustMetadata(t, newOrderRegistry(), "order"),
		Registry: registry,
	})
	ep.Register(mux)

	rec := doGet(t, mux, "/orders/o1/snapshot?version=x")
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rec.Code)
	}
}
