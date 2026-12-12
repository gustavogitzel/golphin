package snapshotter

import (
	"context"
	"errors"
	"testing"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/snapshotstore"
)

func TestNewThresholdValidation(t *testing.T) {
	repo := &mockAggregateRepository{}

	t.Run("empty aggregate name", func(t *testing.T) {
		if _, err := NewThreshold[testID, testRoot]("", repo, 3); err == nil {
			t.Fatal("expected error for empty aggregate name")
		}
	})
	t.Run("non-positive threshold", func(t *testing.T) {
		if _, err := NewThreshold[testID, testRoot]("test", repo, 0); err == nil {
			t.Fatal("expected error for non-positive threshold")
		}
	})
}

func TestNewSnapshotterValidation(t *testing.T) {
	aggregateRegistry := newAggregateRegistry()
	eventStore := newEventStoreRegistry(aggregateRegistry, &mockEventRepository{})
	snapshotStore := newSnapshotStoreRegistry(aggregateRegistry, &mockSnapshotRepository{})

	th, err := NewThreshold[testID, testRoot]("test", &mockAggregateRepository{}, 3)
	if err != nil {
		t.Fatalf("NewThreshold: %v", err)
	}

	t.Run("nil event store registry", func(t *testing.T) {
		if _, err := NewSnapshotter(SnapshotterConfig{
			SnapshotStoreRegistry: snapshotStore,
			AggregateRegistry:     aggregateRegistry,
			Thresholds:            []Threshold{th},
		}); err == nil {
			t.Fatal("expected error for nil event store registry")
		}
	})
	t.Run("nil snapshot store registry", func(t *testing.T) {
		if _, err := NewSnapshotter(SnapshotterConfig{
			EventStoreRegistry: eventStore,
			AggregateRegistry:  aggregateRegistry,
			Thresholds:         []Threshold{th},
		}); err == nil {
			t.Fatal("expected error for nil snapshot store registry")
		}
	})
	t.Run("nil aggregate registry", func(t *testing.T) {
		if _, err := NewSnapshotter(SnapshotterConfig{
			EventStoreRegistry:    eventStore,
			SnapshotStoreRegistry: snapshotStore,
			Thresholds:            []Threshold{th},
		}); err == nil {
			t.Fatal("expected error for nil aggregate registry")
		}
	})
	t.Run("empty thresholds", func(t *testing.T) {
		if _, err := NewSnapshotter(SnapshotterConfig{
			EventStoreRegistry:    eventStore,
			SnapshotStoreRegistry: snapshotStore,
			AggregateRegistry:     aggregateRegistry,
		}); err == nil {
			t.Fatal("expected error for empty thresholds")
		}
	})
	t.Run("duplicate threshold", func(t *testing.T) {
		if _, err := NewSnapshotter(SnapshotterConfig{
			EventStoreRegistry:    eventStore,
			SnapshotStoreRegistry: snapshotStore,
			AggregateRegistry:     aggregateRegistry,
			Thresholds:            []Threshold{th, th},
		}); err == nil {
			t.Fatal("expected error for duplicate threshold")
		}
	})
	t.Run("unregistered aggregate", func(t *testing.T) {
		other, err := NewThreshold[testID, testRoot]("unregistered", &mockAggregateRepository{}, 3)
		if err != nil {
			t.Fatalf("NewThreshold: %v", err)
		}
		if _, err := NewSnapshotter(SnapshotterConfig{
			EventStoreRegistry:    eventStore,
			SnapshotStoreRegistry: snapshotStore,
			AggregateRegistry:     aggregateRegistry,
			Thresholds:            []Threshold{other},
		}); err == nil {
			t.Fatal("expected error for unregistered aggregate")
		}
	})
}

func TestTakeSnapshotIfNeededBelowThreshold(t *testing.T) {
	// snapshot at 5, stream at 7 -> 2 versions, threshold 3 -> no snapshot.
	instance := golphin.AggregateInstance[testID, testRoot]{Root: testRoot{"o1"}, Version: 7}
	h := newSnapshotterHarness(7, 5, 3, instance)

	if err := h.snapshotter.TakeSnapshotIfNeeded(context.Background(), testID("o1")); err != nil {
		t.Fatalf("TakeSnapshotIfNeeded: %v", err)
	}
	if len(h.snapshotRepo.saved) != 0 {
		t.Fatalf("saved snapshots = %d, want 0", len(h.snapshotRepo.saved))
	}
}

func TestTakeSnapshotIfNeededAtThreshold(t *testing.T) {
	// snapshot at 5, stream at 8 -> 3 versions, threshold 3 -> snapshot taken.
	instance := golphin.AggregateInstance[testID, testRoot]{Root: testRoot{"o1"}, Version: 8}
	h := newSnapshotterHarness(8, 5, 3, instance)

	if err := h.snapshotter.TakeSnapshotIfNeeded(context.Background(), testID("o1")); err != nil {
		t.Fatalf("TakeSnapshotIfNeeded: %v", err)
	}
	if len(h.snapshotRepo.saved) != 1 {
		t.Fatalf("saved snapshots = %d, want 1", len(h.snapshotRepo.saved))
	}
	if got := h.snapshotRepo.saved[0].Version; got != 8 {
		t.Fatalf("saved snapshot version = %d, want 8", got)
	}
}

func TestTakeSnapshotIfNeededNoPriorSnapshot(t *testing.T) {
	// no snapshot yet (0), stream at 10 -> snapshot taken.
	instance := golphin.AggregateInstance[testID, testRoot]{Root: testRoot{"o1"}, Version: 10}
	h := newSnapshotterHarness(10, 0, 5, instance)

	if err := h.snapshotter.TakeSnapshotIfNeeded(context.Background(), testID("o1")); err != nil {
		t.Fatalf("TakeSnapshotIfNeeded: %v", err)
	}
	if len(h.snapshotRepo.saved) != 1 {
		t.Fatalf("saved snapshots = %d, want 1", len(h.snapshotRepo.saved))
	}
}

func TestTakeSnapshotIfNeededEmptyRange(t *testing.T) {
	// snapshot at 6, stream at 4 -> empty range (start > end) -> no snapshot.
	instance := golphin.AggregateInstance[testID, testRoot]{Root: testRoot{"o1"}, Version: 4}
	h := newSnapshotterHarness(4, 6, 1, instance)

	if err := h.snapshotter.TakeSnapshotIfNeeded(context.Background(), testID("o1")); err != nil {
		t.Fatalf("TakeSnapshotIfNeeded: %v", err)
	}
	if len(h.snapshotRepo.saved) != 0 {
		t.Fatalf("saved snapshots = %d, want 0", len(h.snapshotRepo.saved))
	}
}

func TestTakeSnapshotIfNeededAggregateNotFound(t *testing.T) {
	// repository loads a zero instance (aggregate does not exist) -> no snapshot.
	instance := golphin.AggregateInstance[testID, testRoot]{}
	h := newSnapshotterHarness(8, 5, 1, instance)

	if err := h.snapshotter.TakeSnapshotIfNeeded(context.Background(), testID("o1")); err != nil {
		t.Fatalf("TakeSnapshotIfNeeded: %v", err)
	}
	if len(h.snapshotRepo.saved) != 0 {
		t.Fatalf("saved snapshots = %d, want 0", len(h.snapshotRepo.saved))
	}
}

func TestTakeSnapshotIfNeededSwallowsConcurrencyError(t *testing.T) {
	instance := golphin.AggregateInstance[testID, testRoot]{Root: testRoot{"o1"}, Version: 8}
	h := newSnapshotterHarness(8, 5, 3, instance)

	h.snapshotRepo.saveErr = snapshotstore.SnapshotStoreOptimisticConcurrencyError{
		SnapshotID:     golphin.AggregateKey{AggregateType: "test", AggregateID: "o1"},
		CurrentVersion: 9,
		Cause:          errors.New("boom"),
	}

	if err := h.snapshotter.TakeSnapshotIfNeeded(context.Background(), testID("o1")); err != nil {
		t.Fatalf("TakeSnapshotIfNeeded: %v (concurrency error must be swallowed)", err)
	}
}

func TestTakeSnapshotIfNeededThresholdNotFound(t *testing.T) {
	aggregateRegistry, _ := golphin.NewAggregateRegistry(
		golphin.Register("test", func(s string) testID { return testID(s) }),
		golphin.Register("other", func(s string) otherID { return otherID(s) }),
	)
	eventStore := newEventStoreRegistry(aggregateRegistry, &mockEventRepository{latestVersion: 5})
	snapshotStore := newSnapshotStoreRegistry(aggregateRegistry, &mockSnapshotRepository{})

	th, err := NewThreshold[otherID, otherRoot]("other", &mockOtherRepository{}, 3)
	if err != nil {
		t.Fatalf("NewThreshold: %v", err)
	}
	s, err := NewSnapshotter(SnapshotterConfig{
		EventStoreRegistry:    eventStore,
		SnapshotStoreRegistry: snapshotStore,
		AggregateRegistry:     aggregateRegistry,
		Thresholds:            []Threshold{th},
	})
	if err != nil {
		t.Fatalf("NewSnapshotter: %v", err)
	}

	err = s.TakeSnapshotIfNeeded(context.Background(), testID("o1"))
	var nf ThresholdNotFoundError
	if !errors.As(err, &nf) {
		t.Fatalf("error = %v, want ThresholdNotFoundError", err)
	}
}

func TestTakeSnapshotIfNeededLoadError(t *testing.T) {
	instance := golphin.AggregateInstance[testID, testRoot]{Root: testRoot{"o1"}, Version: 8}
	h := newSnapshotterHarness(8, 5, 3, instance)
	h.aggregateRepo.loadErr = errors.New("load boom")

	if err := h.snapshotter.TakeSnapshotIfNeeded(context.Background(), testID("o1")); err == nil {
		t.Fatal("expected load error to propagate")
	}
}

func TestTakeSnapshotIfNeededSaveError(t *testing.T) {
	instance := golphin.AggregateInstance[testID, testRoot]{Root: testRoot{"o1"}, Version: 8}
	h := newSnapshotterHarness(8, 5, 3, instance)
	h.snapshotRepo.saveErr = errors.New("save boom")

	if err := h.snapshotter.TakeSnapshotIfNeeded(context.Background(), testID("o1")); err == nil {
		t.Fatal("expected save error to propagate")
	}
}

func TestTakeSnapshotIfNeededSnapshotCheckError(t *testing.T) {
	instance := golphin.AggregateInstance[testID, testRoot]{Root: testRoot{"o1"}, Version: 8}
	h := newSnapshotterHarness(8, 5, 3, instance)
	h.snapshotRepo.readErr = errors.New("snapshot read boom")

	if err := h.snapshotter.TakeSnapshotIfNeeded(context.Background(), testID("o1")); err == nil {
		t.Fatal("expected snapshot check error to propagate")
	}
}

func TestTakeSnapshotIfNeededEventStoreCheckError(t *testing.T) {
	instance := golphin.AggregateInstance[testID, testRoot]{Root: testRoot{"o1"}, Version: 8}
	h := newSnapshotterHarness(8, 5, 3, instance)
	h.eventRepo.readErr = errors.New("stream read boom")

	if err := h.snapshotter.TakeSnapshotIfNeeded(context.Background(), testID("o1")); err == nil {
		t.Fatal("expected event store check error to propagate")
	}
}

func TestTakeSnapshotIfNeededUnknownIDType(t *testing.T) {
	instance := golphin.AggregateInstance[testID, testRoot]{Root: testRoot{"o1"}, Version: 8}
	h := newSnapshotterHarness(8, 5, 3, instance)

	err := h.snapshotter.TakeSnapshotIfNeeded(context.Background(), testID2("o1"))
	var nf golphin.AggregateMetadataNotFoundError
	if !errors.As(err, &nf) {
		t.Fatalf("error = %v, want AggregateMetadataNotFoundError", err)
	}
}

func TestErrorMessages(t *testing.T) {
	if got := (ThresholdNotFoundError{AggregateName: "order"}).Error(); got != `no snapshot threshold found for aggregate root type "order"` {
		t.Fatalf("ThresholdNotFoundError.Error() = %q", got)
	}
}

// --- decorator application ---

type recordingMiddleware struct {
	checkCalls int
	takeCalls  int
}

func (d *recordingMiddleware) check(next CheckSnapshotFunc) CheckSnapshotFunc {
	return func(ctx context.Context, aggregateID golphin.AggregateID) (golphin.VersionRange, error) {
		d.checkCalls++
		return next(ctx, aggregateID)
	}
}

func (d *recordingMiddleware) take(next TakeSnapshotFunc) TakeSnapshotFunc {
	return func(ctx context.Context, aggregateID golphin.AggregateID) error {
		d.takeCalls++
		return next(ctx, aggregateID)
	}
}

func TestTakeSnapshotIfNeededMiddlewaresApplied(t *testing.T) {
	instance := golphin.AggregateInstance[testID, testRoot]{Root: testRoot{"o1"}, Version: 8}
	h := newSnapshotterHarness(8, 5, 3, instance)

	rec := &recordingMiddleware{}
	// Rebuild the snapshotter with a recording decorator.
	s, err := NewSnapshotter(SnapshotterConfig{
		EventStoreRegistry:    h.snapshotter.eventStoreRegistry,
		SnapshotStoreRegistry: h.snapshotter.snapshotStoreRegistry,
		AggregateRegistry:     h.snapshotter.aggregateRegistry,
		Thresholds:            []Threshold{mustThreshold[testID, testRoot]("test", h.aggregateRepo, 3)},
		Middlewares:           []SnapshotterMiddleware{{CheckSnapshot: rec.check, TakeSnapshot: rec.take}},
	})
	if err != nil {
		t.Fatalf("NewSnapshotter: %v", err)
	}

	if err := s.TakeSnapshotIfNeeded(context.Background(), testID("o1")); err != nil {
		t.Fatalf("TakeSnapshotIfNeeded: %v", err)
	}
	if rec.checkCalls != 1 {
		t.Fatalf("check calls = %d, want 1", rec.checkCalls)
	}
	if rec.takeCalls != 1 {
		t.Fatalf("take calls = %d, want 1", rec.takeCalls)
	}
}

func TestTakeSnapshotIfNeededMiddlewareSkipsTakeBelowThreshold(t *testing.T) {
	instance := golphin.AggregateInstance[testID, testRoot]{Root: testRoot{"o1"}, Version: 7}
	h := newSnapshotterHarness(7, 5, 3, instance)

	rec := &recordingMiddleware{}
	s, err := NewSnapshotter(SnapshotterConfig{
		EventStoreRegistry:    h.snapshotter.eventStoreRegistry,
		SnapshotStoreRegistry: h.snapshotter.snapshotStoreRegistry,
		AggregateRegistry:     h.snapshotter.aggregateRegistry,
		Thresholds:            []Threshold{mustThreshold[testID, testRoot]("test", h.aggregateRepo, 3)},
		Middlewares:           []SnapshotterMiddleware{{CheckSnapshot: rec.check, TakeSnapshot: rec.take}},
	})
	if err != nil {
		t.Fatalf("NewSnapshotter: %v", err)
	}

	if err := s.TakeSnapshotIfNeeded(context.Background(), testID("o1")); err != nil {
		t.Fatalf("TakeSnapshotIfNeeded: %v", err)
	}
	if rec.checkCalls != 1 {
		t.Fatalf("check calls = %d, want 1", rec.checkCalls)
	}
	if rec.takeCalls != 0 {
		t.Fatalf("take calls = %d, want 0", rec.takeCalls)
	}
}

// mustThreshold builds a Threshold, failing the test on error.
func mustThreshold[ID golphin.AggregateID, A golphin.AggregateRoot[ID]](name string, repo golphin.AggregateRepository[ID, A], value int) Threshold {
	th, err := NewThreshold[ID, A](name, repo, value)
	if err != nil {
		panic(err)
	}
	return th
}

// --- other aggregate type ---

type otherID string

func (id otherID) String() string { return string(id) }

type otherRoot struct{ id string }

func (r otherRoot) ID() otherID { return otherID(r.id) }

var _ golphin.AggregateRoot[otherID] = otherRoot{}

type mockOtherRepository struct{}

func (r *mockOtherRepository) Load(_ context.Context, _ otherID) (golphin.AggregateInstance[otherID, otherRoot], error) {
	return golphin.AggregateInstance[otherID, otherRoot]{}, nil
}

func (r *mockOtherRepository) LoadVersion(_ context.Context, _ otherID, _ golphin.Version) (golphin.AggregateInstance[otherID, otherRoot], error) {
	return golphin.AggregateInstance[otherID, otherRoot]{}, nil
}

// testID2 is a distinct Go type that is NOT registered in the aggregate
// registry, used to exercise the unknown-id-type path.
type testID2 string

func (id testID2) String() string { return string(id) }
