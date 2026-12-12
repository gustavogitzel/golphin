package schemastore

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/gustavogitzel/golphin/serialization"
)

func TestSchemaIDString(t *testing.T) {
	tests := []struct {
		name string
		id   SchemaID
		want string
	}{
		{
			name: "json jackson",
			id:   SchemaID{Encoding: serialization.JSON, Provider: serialization.JACKSON, SchemaType: "event"},
			want: "json:jackson:event",
		},
		{
			name: "binary avro",
			id:   SchemaID{Encoding: serialization.BINARY, Provider: serialization.AVRO, SchemaType: "payment"},
			want: "binary:avro:payment",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.id.String(); got != tt.want {
				t.Fatalf("String() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestSchemaIDFromKey(t *testing.T) {
	t.Run("derives from key dropping version", func(t *testing.T) {
		key := serialization.SchemaKey{
			Encoding:      serialization.JSON,
			Provider:      serialization.JACKSON,
			SchemaType:    "event",
			SchemaVersion: "1",
		}
		got, err := SchemaIDFromKey(key)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		want := SchemaID{Encoding: serialization.JSON, Provider: serialization.JACKSON, SchemaType: "event"}
		if got != want {
			t.Fatalf("SchemaIDFromKey() = %+v, want %+v", got, want)
		}
	})

	t.Run("fails when schema type is empty", func(t *testing.T) {
		key := serialization.SchemaKey{
			Encoding:      serialization.JSON,
			Provider:      serialization.JACKSON,
			SchemaVersion: "1",
		}
		_, err := SchemaIDFromKey(key)
		var invalid InvalidSchemaIDError
		if !errors.As(err, &invalid) {
			t.Fatalf("expected InvalidSchemaIDError, got %v", err)
		}
	})
}

func TestSchemaStoreRegisterAndGet(t *testing.T) {
	store := mustSchemaStore(t, newMockRepository(), noopChecker{})

	key := testKey()
	if err := store.Register(context.Background(), key, testDefinition, serialization.BackwardTransitive); err != nil {
		t.Fatalf("Register() error = %v", err)
	}

	got, err := store.Get(context.Background(), key)
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if got != testDefinition {
		t.Fatalf("Get() = %q, want %q", got, testDefinition)
	}
}

func TestSchemaStoreGetNotFound(t *testing.T) {
	store := mustSchemaStore(t, newMockRepository(), noopChecker{})

	_, err := store.Get(context.Background(), testKey())
	var notFound SchemaNotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("expected SchemaNotFoundError, got %v", err)
	}
}

func TestSchemaStoreRegisterConflict(t *testing.T) {
	store := mustSchemaStore(t, newMockRepository(), noopChecker{})
	key := testKey()

	if err := store.Register(context.Background(), key, "schema1", serialization.BackwardTransitive); err != nil {
		t.Fatalf("first Register() error = %v", err)
	}

	err := store.Register(context.Background(), key, "schema2", serialization.BackwardTransitive)
	var conflict SchemaConflictError
	if !errors.As(err, &conflict) {
		t.Fatalf("expected SchemaConflictError, got %v", err)
	}
}

func TestSchemaStoreRegisterIdempotent(t *testing.T) {
	store := mustSchemaStore(t, newMockRepository(), noopChecker{})
	key := testKey()

	if err := store.Register(context.Background(), key, testDefinition, serialization.BackwardTransitive); err != nil {
		t.Fatalf("first Register() error = %v", err)
	}
	if err := store.Register(context.Background(), key, testDefinition, serialization.BackwardTransitive); err != nil {
		t.Fatalf("second Register() error = %v", err)
	}

	got, err := store.Get(context.Background(), key)
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if got != testDefinition {
		t.Fatalf("Get() = %q, want %q", got, testDefinition)
	}
}

func TestSchemaStoreUnsupportedEncoding(t *testing.T) {
	repo := newMockRepository()
	checker := newSelectiveChecker(ep{serialization.BINARY, serialization.AVRO})
	store := mustSchemaStore(t, repo, checker)

	key := testKey() // JSON + JACKSON (unsupported)

	if err := store.Register(context.Background(), key, testDefinition, serialization.BackwardTransitive); err != nil {
		t.Fatalf("Register() error = %v", err)
	}
	if repo.saveCalls != 0 {
		t.Fatalf("saveCalls = %d, want 0", repo.saveCalls)
	}

	got, err := store.Get(context.Background(), key)
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if got != "" {
		t.Fatalf("Get() = %q, want empty", got)
	}
}

func TestSchemaStoreConcurrencyRecovery(t *testing.T) {
	repo := &concurrentRepository{firstCall: true, registered: testDefinition}
	store := mustSchemaStore(t, repo, noopChecker{})

	if err := store.Register(context.Background(), testKey(), testDefinition, serialization.BackwardTransitive); err != nil {
		t.Fatalf("Register() error = %v", err)
	}

	got, err := store.Get(context.Background(), testKey())
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if got != testDefinition {
		t.Fatalf("Get() = %q, want %q", got, testDefinition)
	}
}

type concurrentRepository struct {
	mu         sync.Mutex
	firstCall  bool
	registered serialization.SchemaDefinition
}

func (r *concurrentRepository) ValidateSchema(context.Context) error { return nil }

func (r *concurrentRepository) ListVersions(context.Context, SchemaID) (map[serialization.SchemaVersion]serialization.SchemaDefinition, error) {
	return nil, nil
}

func (r *concurrentRepository) Get(context.Context, SchemaID, serialization.SchemaVersion) (serialization.SchemaDefinition, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.firstCall {
		return "", nil
	}
	return r.registered, nil
}

func (r *concurrentRepository) Save(_ context.Context, id SchemaID, version serialization.SchemaVersion, _ serialization.SchemaDefinition) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.firstCall = false
	return SchemaConcurrencyError{ID: id, Version: version, RegisteredSchemaDefinition: r.registered}
}
