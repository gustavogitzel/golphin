package schemastore

import (
	"context"
	"errors"
	"testing"

	"github.com/gustavogitzel/golphin/serialization"
)

// --- repositories that fail at specific steps ---

type failingListRepo struct{ *mockRepository }

func (failingListRepo) ListVersions(context.Context, SchemaID) (map[serialization.SchemaVersion]serialization.SchemaDefinition, error) {
	return nil, errors.New("list failed")
}

type failingSaveRepo struct{ *mockRepository }

func (failingSaveRepo) Save(context.Context, SchemaID, serialization.SchemaVersion, serialization.SchemaDefinition) error {
	return errors.New("save failed")
}

type failingGetRepo struct{ *mockRepository }

func (failingGetRepo) Get(context.Context, SchemaID, serialization.SchemaVersion) (serialization.SchemaDefinition, error) {
	return "", errors.New("get failed")
}

type failingChecker struct{}

func (failingChecker) Supports(serialization.Encoding, serialization.Provider) bool { return true }

func (failingChecker) CheckCompatibility(serialization.SchemaKey, serialization.SchemaDefinition, map[serialization.SchemaVersion]serialization.SchemaDefinition, serialization.SchemaCompatibilityMode) error {
	return errors.New("incompatible")
}

func TestRegisterListVersionsError(t *testing.T) {
	store := mustSchemaStore(t, failingListRepo{newMockRepository()}, noopChecker{})
	err := store.Register(context.Background(), testKey(), testDefinition, serialization.BackwardTransitive)
	if err == nil || err.Error() != "list failed" {
		t.Fatalf("Register() error = %v, want list failed", err)
	}
}

func TestRegisterCompatibilityError(t *testing.T) {
	store := mustSchemaStore(t, newMockRepository(), failingChecker{})
	err := store.Register(context.Background(), testKey(), testDefinition, serialization.BackwardTransitive)
	if err == nil || err.Error() != "incompatible" {
		t.Fatalf("Register() error = %v, want incompatible", err)
	}
}

func TestRegisterSaveError(t *testing.T) {
	store := mustSchemaStore(t, failingSaveRepo{newMockRepository()}, noopChecker{})
	err := store.Register(context.Background(), testKey(), testDefinition, serialization.BackwardTransitive)
	if err == nil || err.Error() != "save failed" {
		t.Fatalf("Register() error = %v, want save failed", err)
	}
}

func TestGetRepositoryError(t *testing.T) {
	store := mustSchemaStore(t, failingGetRepo{newMockRepository()}, noopChecker{})
	_, err := store.Get(context.Background(), testKey())
	if err == nil || err.Error() != "get failed" {
		t.Fatalf("Get() error = %v, want get failed", err)
	}
}

func TestRegisterAndGetWithEmptySchemaType(t *testing.T) {
	store := mustSchemaStore(t, newMockRepository(), noopChecker{})

	key := testKey()
	key.SchemaType = ""

	if err := store.Register(context.Background(), key, testDefinition, serialization.BackwardTransitive); err == nil {
		t.Fatal("Register() expected InvalidSchemaIDError, got nil")
	} else {
		var invalid InvalidSchemaIDError
		if !errors.As(err, &invalid) {
			t.Fatalf("Register() error = %v, want InvalidSchemaIDError", err)
		}
	}

	if _, err := store.Get(context.Background(), key); err == nil {
		t.Fatal("Get() expected InvalidSchemaIDError, got nil")
	} else {
		var invalid InvalidSchemaIDError
		if !errors.As(err, &invalid) {
			t.Fatalf("Get() error = %v, want InvalidSchemaIDError", err)
		}
	}
}

// --- middleware error propagation through cache and serialization ---

func TestCacheRegisterPropagatesError(t *testing.T) {
	repo := failingSaveRepo{newMockRepository()}
	store := mustSchemaStore(t, repo, noopChecker{}, WithCache(NewCache()))

	err := store.Register(context.Background(), testKey(), testDefinition, serialization.BackwardTransitive)
	if err == nil || err.Error() != "save failed" {
		t.Fatalf("Register() error = %v, want save failed", err)
	}
}

func TestCacheGetPropagatesError(t *testing.T) {
	repo := failingGetRepo{newMockRepository()}
	store := mustSchemaStore(t, repo, noopChecker{}, WithCache(NewCache()))

	_, err := store.Get(context.Background(), testKey())
	if err == nil || err.Error() != "get failed" {
		t.Fatalf("Get() error = %v, want get failed", err)
	}
}

func TestGetMiddlewareInvoked(t *testing.T) {
	called := false
	mw := func(next GetFunc) GetFunc {
		return func(ctx context.Context, key serialization.SchemaKey) (serialization.SchemaDefinition, error) {
			called = true
			return next(ctx, key)
		}
	}
	store := mustSchemaStore(t, newMockRepository(), noopChecker{}, WithGetMiddleware(mw))
	if err := store.Register(context.Background(), testKey(), testDefinition, serialization.BackwardTransitive); err != nil {
		t.Fatalf("Register() error = %v", err)
	}
	if _, err := store.Get(context.Background(), testKey()); err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if !called {
		t.Fatal("get middleware was not invoked")
	}
}

func TestSerializerMiddlewarePropagatesError(t *testing.T) {
	store := newFakeStore()
	wrapped := SchemaStoreSerializerMiddleware(store)(serialization.SerializeFunc(func(_ context.Context, v any) (serialization.SerializedData, error) {
		return serialization.SerializedData{}, errors.New("serialize failed")
	}))
	if _, err := wrapped(context.Background(), "value"); err == nil || err.Error() != "serialize failed" {
		t.Fatalf("wrapped Serialize() error = %v, want serialize failed", err)
	}
}

func TestCollectionSerializerMiddlewareSkipsIncompleteSchema(t *testing.T) {
	store := newFakeStore()
	wrapped := SchemaStoreCollectionSerializerMiddleware(store)(serialization.CollectionSerializeFunc(func(_ context.Context, values any) (serialization.SerializedData, error) {
		return serialization.SerializedData{Encoding: serialization.JSON, Provider: serialization.JACKSON}, nil
	}))
	if _, err := wrapped(context.Background(), []string{"a"}); err != nil {
		t.Fatalf("wrapped SerializeCollection() error = %v", err)
	}
	if len(store.registered) != 0 {
		t.Fatalf("registered = %d, want 0", len(store.registered))
	}
}

// failingStore returns a non-not-found error from Get.
type failingStore struct{}

func (failingStore) Register(context.Context, serialization.SchemaKey, serialization.SchemaDefinition, serialization.SchemaCompatibilityMode) error {
	return nil
}

func (failingStore) Get(context.Context, serialization.SchemaKey) (serialization.SchemaDefinition, error) {
	return "", errors.New("store failed")
}

func TestDeserializerMiddlewarePropagatesNonNotFoundError(t *testing.T) {
	wrapped := SchemaStoreDeserializerMiddleware(failingStore{})(serialization.DeserializeFunc(func(_ context.Context, data serialization.SerializedData, target any) error {
		return nil
	}))
	data := serialization.SerializedData{Encoding: serialization.JSON, Provider: serialization.JACKSON, SchemaType: "event", SchemaVersion: "1"}
	if err := wrapped(context.Background(), data, nil); err == nil || err.Error() != "store failed" {
		t.Fatalf("wrapped Deserialize() error = %v, want store failed", err)
	}
}

func TestCollectionDeserializerMiddlewareSkipsWhenDefinitionPresent(t *testing.T) {
	store := newFakeStore()
	var received serialization.SchemaDefinition
	wrapped := SchemaStoreCollectionDeserializerMiddleware(store)(serialization.CollectionDeserializeFunc(func(_ context.Context, data serialization.SerializedData, target any) error {
		received = data.SchemaDefinition
		return nil
	}))
	data := fullSchemaData()
	if err := wrapped(context.Background(), data, nil); err != nil {
		t.Fatalf("wrapped DeserializeCollection() error = %v", err)
	}
	if received != "definition" {
		t.Fatalf("SchemaDefinition = %q, want unchanged %q", received, "definition")
	}
}
