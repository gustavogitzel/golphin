package schemastore

import (
	"context"
	"errors"
	"testing"

	"github.com/gustavogitzel/golphin/serialization"
)

func TestCacheSkipsSecondRegister(t *testing.T) {
	repo := newMockRepository()
	store := mustSchemaStore(t, repo, noopChecker{}, WithCache(NewCache()))
	key := testKey()

	if err := store.Register(context.Background(), key, testDefinition, serialization.BackwardTransitive); err != nil {
		t.Fatalf("first Register() error = %v", err)
	}
	if err := store.Register(context.Background(), key, testDefinition, serialization.BackwardTransitive); err != nil {
		t.Fatalf("second Register() error = %v", err)
	}

	if repo.saveCalls != 1 {
		t.Fatalf("saveCalls = %d, want 1", repo.saveCalls)
	}
}

func TestCacheServesGet(t *testing.T) {
	repo := newMockRepository()
	store := mustSchemaStore(t, repo, noopChecker{}, WithCache(NewCache()))
	key := testKey()

	if err := store.Register(context.Background(), key, testDefinition, serialization.BackwardTransitive); err != nil {
		t.Fatalf("Register() error = %v", err)
	}
	getCallsAfterRegister := repo.getCalls

	for i := 0; i < 3; i++ {
		got, err := store.Get(context.Background(), key)
		if err != nil {
			t.Fatalf("Get() error = %v", err)
		}
		if got != testDefinition {
			t.Fatalf("Get() = %q, want %q", got, testDefinition)
		}
	}

	if repo.getCalls != getCallsAfterRegister {
		t.Fatalf("getCalls grew from %d to %d, expected no repository hit", getCallsAfterRegister, repo.getCalls)
	}
}

func TestCacheDoesNotCacheErrors(t *testing.T) {
	repo := newMockRepository()
	store := mustSchemaStore(t, repo, noopChecker{}, WithCache(NewCache()))
	key := testKey()

	for i := 0; i < 2; i++ {
		if _, err := store.Get(context.Background(), key); err == nil {
			t.Fatalf("expected error on missing schema, got nil")
		}
	}

	if repo.getCalls != 2 {
		t.Fatalf("getCalls = %d, want 2 (errors must not be cached)", repo.getCalls)
	}
}

func TestMiddlewareInvokedInOrder(t *testing.T) {
	var order []string
	recorder := func(name string) RegisterMiddleware {
		return func(next RegisterFunc) RegisterFunc {
			return func(ctx context.Context, key serialization.SchemaKey, definition serialization.SchemaDefinition, mode serialization.SchemaCompatibilityMode) error {
				order = append(order, name)
				return next(ctx, key, definition, mode)
			}
		}
	}

	store := mustSchemaStore(t, newMockRepository(), noopChecker{},
		WithRegisterMiddleware(recorder("first")),
		WithRegisterMiddleware(recorder("second")),
	)
	if err := store.Register(context.Background(), testKey(), testDefinition, serialization.BackwardTransitive); err != nil {
		t.Fatalf("Register() error = %v", err)
	}

	want := []string{"first", "second"}
	if len(order) != len(want) {
		t.Fatalf("order = %v, want %v", order, want)
	}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("order = %v, want %v", order, want)
		}
	}
}

func TestMiddlewareErrorPropagation(t *testing.T) {
	boom := errors.New("middleware failed")
	failing := func(next RegisterFunc) RegisterFunc {
		return func(context.Context, serialization.SchemaKey, serialization.SchemaDefinition, serialization.SchemaCompatibilityMode) error {
			return boom
		}
	}

	store := mustSchemaStore(t, newMockRepository(), noopChecker{}, WithRegisterMiddleware(failing))
	err := store.Register(context.Background(), testKey(), testDefinition, serialization.BackwardTransitive)
	if !errors.Is(err, boom) {
		t.Fatalf("expected middleware error to propagate, got %v", err)
	}
}
