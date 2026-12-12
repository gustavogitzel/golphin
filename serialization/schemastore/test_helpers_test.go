package schemastore

import (
	"context"
	"sync"
	"testing"

	"github.com/gustavogitzel/golphin/serialization"
)

// mustSchemaStore builds a SchemaStore and fails the test on error.
func mustSchemaStore(t *testing.T, repository SchemaRepository, checker serialization.SchemaCompatibilityChecker, opts ...Option) SchemaStore {
	t.Helper()
	store, err := NewSchemaStore(repository, checker, opts...)
	if err != nil {
		t.Fatalf("NewSchemaStore: %v", err)
	}
	return store
}

type key struct {
	id      SchemaID
	version serialization.SchemaVersion
}

// mockRepository is an in-memory SchemaRepository for tests.
type mockRepository struct {
	mu        sync.Mutex
	store     map[key]serialization.SchemaDefinition
	getCalls  int
	saveCalls int
}

func newMockRepository() *mockRepository {
	return &mockRepository{store: make(map[key]serialization.SchemaDefinition)}
}

func (r *mockRepository) ValidateSchema(context.Context) error { return nil }

func (r *mockRepository) ListVersions(_ context.Context, id SchemaID) (map[serialization.SchemaVersion]serialization.SchemaDefinition, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make(map[serialization.SchemaVersion]serialization.SchemaDefinition)
	for k, v := range r.store {
		if k.id == id {
			out[k.version] = v
		}
	}
	return out, nil
}

func (r *mockRepository) Save(_ context.Context, id SchemaID, version serialization.SchemaVersion, definition serialization.SchemaDefinition) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.saveCalls++
	r.store[key{id, version}] = definition
	return nil
}

func (r *mockRepository) Get(_ context.Context, id SchemaID, version serialization.SchemaVersion) (serialization.SchemaDefinition, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.getCalls++
	return r.store[key{id, version}], nil
}

type noopChecker struct{}

func (noopChecker) Supports(serialization.Encoding, serialization.Provider) bool { return true }

func (noopChecker) CheckCompatibility(serialization.SchemaKey, serialization.SchemaDefinition, map[serialization.SchemaVersion]serialization.SchemaDefinition, serialization.SchemaCompatibilityMode) error {
	return nil
}

type ep struct {
	encoding serialization.Encoding
	provider serialization.Provider
}

type selectiveChecker struct {
	supported map[ep]bool
}

func newSelectiveChecker(pairs ...ep) *selectiveChecker {
	m := make(map[ep]bool, len(pairs))
	for _, p := range pairs {
		m[p] = true
	}
	return &selectiveChecker{supported: m}
}

func (c *selectiveChecker) Supports(e serialization.Encoding, p serialization.Provider) bool {
	return c.supported[ep{e, p}]
}

func (c *selectiveChecker) CheckCompatibility(serialization.SchemaKey, serialization.SchemaDefinition, map[serialization.SchemaVersion]serialization.SchemaDefinition, serialization.SchemaCompatibilityMode) error {
	return nil
}

func testKey() serialization.SchemaKey {
	return serialization.SchemaKey{
		Encoding:      serialization.JSON,
		Provider:      serialization.JACKSON,
		SchemaType:    serialization.SchemaType("event"),
		SchemaVersion: serialization.SchemaVersion("1"),
	}
}

const testDefinition serialization.SchemaDefinition = "test-schema"

type registration struct {
	key        serialization.SchemaKey
	definition serialization.SchemaDefinition
	mode       serialization.SchemaCompatibilityMode
}

// fakeStore records registrations and serves a configurable map, for observing
// SchemaStore calls from the serialization middlewares.
type fakeStore struct {
	registered []registration
	schemas    map[serialization.SchemaKey]serialization.SchemaDefinition
}

func newFakeStore() *fakeStore {
	return &fakeStore{schemas: make(map[serialization.SchemaKey]serialization.SchemaDefinition)}
}

func (s *fakeStore) Register(_ context.Context, key serialization.SchemaKey, definition serialization.SchemaDefinition, mode serialization.SchemaCompatibilityMode) error {
	s.registered = append(s.registered, registration{key: key, definition: definition, mode: mode})
	return nil
}

func (s *fakeStore) Get(_ context.Context, key serialization.SchemaKey) (serialization.SchemaDefinition, error) {
	if d, ok := s.schemas[key]; ok {
		return d, nil
	}
	return "", SchemaNotFoundError{}
}
