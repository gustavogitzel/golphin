package golphin

import (
	"context"
	"testing"
)

// stubRepository implements AggregateRepository for tests.
type stubRepository struct {
	instances map[testID]AggregateInstance[testID, testRoot]
}

var _ AggregateRepository[testID, testRoot] = (*stubRepository)(nil)

func (r *stubRepository) Load(_ context.Context, id testID) (AggregateInstance[testID, testRoot], error) {
	i, ok := r.instances[id]
	if !ok {
		return AggregateInstance[testID, testRoot]{}, nil
	}
	return i, nil
}

func (r *stubRepository) LoadVersion(_ context.Context, id testID, version Version) (AggregateInstance[testID, testRoot], error) {
	i, ok := r.instances[id]
	if !ok {
		return AggregateInstance[testID, testRoot]{}, nil
	}
	if i.Version != version {
		return AggregateInstance[testID, testRoot]{}, nil
	}
	return i, nil
}

func TestAggregateRepositoryContract(t *testing.T) {
	repo := &stubRepository{instances: map[testID]AggregateInstance[testID, testRoot]{
		testID("order-1"): {Root: testRoot{id: testID("order-1")}, Version: Version(3)},
	}}

	t.Run("load existing", func(t *testing.T) {
		got, err := repo.Load(context.Background(), testID("order-1"))
		if err != nil {
			t.Fatalf("Load unexpected error: %v", err)
		}
		if got.Version != Version(3) {
			t.Fatalf("Load version = %d, want 3", got.Version)
		}
	})

	t.Run("load missing", func(t *testing.T) {
		got, err := repo.Load(context.Background(), testID("nope"))
		if err != nil {
			t.Fatalf("Load unexpected error: %v", err)
		}
		if got.Root.ID() != "" {
			t.Fatal("missing aggregate must return zero instance")
		}
	})

	t.Run("load version match", func(t *testing.T) {
		got, err := repo.LoadVersion(context.Background(), testID("order-1"), Version(3))
		if err != nil {
			t.Fatalf("LoadVersion unexpected error: %v", err)
		}
		if got.Version != Version(3) {
			t.Fatalf("LoadVersion version = %d, want 3", got.Version)
		}
	})

	t.Run("load version mismatch", func(t *testing.T) {
		got, err := repo.LoadVersion(context.Background(), testID("order-1"), Version(9))
		if err != nil {
			t.Fatalf("LoadVersion unexpected error: %v", err)
		}
		if got.Root.ID() != "" {
			t.Fatal("version mismatch must return zero instance")
		}
	})
}
