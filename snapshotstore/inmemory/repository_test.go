package inmemory

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/snapshotstore"
)

var testTime = time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)

func testSnapshotID() golphin.AggregateKey {
	return golphin.AggregateKey{AggregateType: "test", AggregateID: "agg-1"}
}

func testRaw(version int64) snapshotstore.RawAggregateSnapshot {
	return snapshotstore.RawAggregateSnapshot{
		SnapshotID: testSnapshotID(),
		Version:    golphin.Version(version),
		Schema:     "avro:test:1",
		Data:       []byte(fmt.Sprintf("data-%d", version)),
		TakenOn:    testTime,
	}
}

func TestPersistenceMode(t *testing.T) {
	repo := NewRepository()
	if got := repo.PersistenceMode(); got != snapshotstore.AllVersions {
		t.Fatalf("PersistenceMode() = %v, want %v", got, snapshotstore.AllVersions)
	}
}

func TestValidateSchema(t *testing.T) {
	repo := NewRepository()
	if err := repo.ValidateSchema(context.Background()); err != nil {
		t.Fatalf("ValidateSchema() error = %v, want nil", err)
	}
}

func TestSaveAndReadSnapshot(t *testing.T) {
	repo := NewRepository()
	ctx := context.Background()

	if err := repo.SaveSnapshot(ctx, testRaw(1)); err != nil {
		t.Fatalf("SaveSnapshot(1) error = %v", err)
	}

	got, err := repo.ReadSnapshot(ctx, testSnapshotID(), 1)
	if err != nil {
		t.Fatalf("ReadSnapshot() error = %v", err)
	}
	if got == nil {
		t.Fatal("ReadSnapshot() = nil, want snapshot")
	}
	if got.Version != 1 || string(got.Data) != "data-1" {
		t.Fatalf("ReadSnapshot() = version %d data %q, want version 1 data data-1", got.Version, got.Data)
	}
	if got.Schema != "avro:test:1" || !got.TakenOn.Equal(testTime) {
		t.Fatalf("ReadSnapshot() schema/takenOn = %q/%v, want avro:test:1/%v", got.Schema, got.TakenOn, testTime)
	}
	if got.SnapshotID != testSnapshotID() {
		t.Fatalf("ReadSnapshot() snapshotID = %v, want %v", got.SnapshotID, testSnapshotID())
	}
}

func TestReadSnapshotAbsent(t *testing.T) {
	repo := NewRepository()
	got, err := repo.ReadSnapshot(context.Background(), testSnapshotID(), 1)
	if err != nil {
		t.Fatalf("ReadSnapshot() error = %v", err)
	}
	if got != nil {
		t.Fatalf("ReadSnapshot() = %v, want nil", got)
	}
}

func TestReadLatestSnapshot(t *testing.T) {
	repo := NewRepository()
	ctx := context.Background()
	for _, v := range []int64{1, 3, 2} {
		if err := repo.SaveSnapshot(ctx, testRaw(v)); err != nil {
			t.Fatalf("SaveSnapshot(%d) error = %v", v, err)
		}
	}

	got, err := repo.ReadLatestSnapshot(ctx, testSnapshotID())
	if err != nil {
		t.Fatalf("ReadLatestSnapshot() error = %v", err)
	}
	if got == nil || got.Version != 3 {
		t.Fatalf("ReadLatestSnapshot() version = %v, want 3", got)
	}
}

func TestReadLatestSnapshotEmpty(t *testing.T) {
	repo := NewRepository()
	got, err := repo.ReadLatestSnapshot(context.Background(), testSnapshotID())
	if err != nil {
		t.Fatalf("ReadLatestSnapshot() error = %v", err)
	}
	if got != nil {
		t.Fatalf("ReadLatestSnapshot() = %v, want nil", got)
	}
}

func TestReadLatestSnapshotAfterVersion(t *testing.T) {
	repo := NewRepository()
	ctx := context.Background()
	for _, v := range []int64{1, 2, 4} {
		if err := repo.SaveSnapshot(ctx, testRaw(v)); err != nil {
			t.Fatalf("SaveSnapshot(%d) error = %v", v, err)
		}
	}

	got, err := repo.ReadLatestSnapshotAfterVersion(ctx, testSnapshotID(), 2)
	if err != nil {
		t.Fatalf("ReadLatestSnapshotAfterVersion() error = %v", err)
	}
	if got == nil || got.Version != 4 {
		t.Fatalf("ReadLatestSnapshotAfterVersion() version = %v, want 4", got)
	}

	got, err = repo.ReadLatestSnapshotAfterVersion(ctx, testSnapshotID(), 4)
	if err != nil {
		t.Fatalf("ReadLatestSnapshotAfterVersion() error = %v", err)
	}
	if got != nil {
		t.Fatalf("ReadLatestSnapshotAfterVersion() = %v, want nil", got)
	}
}

func TestReadLatestSnapshotUpToVersion(t *testing.T) {
	repo := NewRepository()
	ctx := context.Background()
	for _, v := range []int64{1, 2, 4} {
		if err := repo.SaveSnapshot(ctx, testRaw(v)); err != nil {
			t.Fatalf("SaveSnapshot(%d) error = %v", v, err)
		}
	}

	got, err := repo.ReadLatestSnapshotUpToVersion(ctx, testSnapshotID(), 3)
	if err != nil {
		t.Fatalf("ReadLatestSnapshotUpToVersion() error = %v", err)
	}
	if got == nil || got.Version != 2 {
		t.Fatalf("ReadLatestSnapshotUpToVersion() version = %v, want 2", got)
	}

	got, err = repo.ReadLatestSnapshotUpToVersion(ctx, testSnapshotID(), 0)
	if err != nil {
		t.Fatalf("ReadLatestSnapshotUpToVersion() error = %v", err)
	}
	if got != nil {
		t.Fatalf("ReadLatestSnapshotUpToVersion() = %v, want nil", got)
	}
}

func TestReadLatestVersion(t *testing.T) {
	repo := NewRepository()
	ctx := context.Background()
	for _, v := range []int64{1, 3, 2} {
		if err := repo.SaveSnapshot(ctx, testRaw(v)); err != nil {
			t.Fatalf("SaveSnapshot(%d) error = %v", v, err)
		}
	}

	got, err := repo.ReadLatestVersion(ctx, testSnapshotID())
	if err != nil {
		t.Fatalf("ReadLatestVersion() error = %v", err)
	}
	if got != 3 {
		t.Fatalf("ReadLatestVersion() = %d, want 3", got)
	}
}

func TestReadLatestVersionEmpty(t *testing.T) {
	repo := NewRepository()
	got, err := repo.ReadLatestVersion(context.Background(), testSnapshotID())
	if err != nil {
		t.Fatalf("ReadLatestVersion() error = %v", err)
	}
	if got != golphin.MinVersion {
		t.Fatalf("ReadLatestVersion() = %d, want MinVersion (%d)", got, golphin.MinVersion)
	}
}

func TestSaveDuplicateReturnsConcurrencyError(t *testing.T) {
	repo := NewRepository()
	ctx := context.Background()

	if err := repo.SaveSnapshot(ctx, testRaw(1)); err != nil {
		t.Fatalf("SaveSnapshot(1) error = %v", err)
	}
	if err := repo.SaveSnapshot(ctx, testRaw(2)); err != nil {
		t.Fatalf("SaveSnapshot(2) error = %v", err)
	}

	err := repo.SaveSnapshot(ctx, testRaw(1))
	var conc snapshotstore.SnapshotStoreOptimisticConcurrencyError
	if !errors.As(err, &conc) {
		t.Fatalf("expected SnapshotStoreOptimisticConcurrencyError, got %v", err)
	}
	if conc.CurrentVersion != 2 {
		t.Fatalf("CurrentVersion = %d, want 2", conc.CurrentVersion)
	}
	if conc.SnapshotID != testSnapshotID() {
		t.Fatalf("SnapshotID = %v, want %v", conc.SnapshotID, testSnapshotID())
	}
}

func TestRemoveSnapshot(t *testing.T) {
	repo := NewRepository()
	ctx := context.Background()
	if err := repo.SaveSnapshot(ctx, testRaw(1)); err != nil {
		t.Fatalf("SaveSnapshot(1) error = %v", err)
	}
	if err := repo.SaveSnapshot(ctx, testRaw(2)); err != nil {
		t.Fatalf("SaveSnapshot(2) error = %v", err)
	}

	if err := repo.RemoveSnapshot(ctx, testSnapshotID(), 1); err != nil {
		t.Fatalf("RemoveSnapshot() error = %v", err)
	}

	if got, _ := repo.ReadSnapshot(ctx, testSnapshotID(), 1); got != nil {
		t.Fatalf("ReadSnapshot(1) = %v, want nil after removal", got)
	}
	if got, _ := repo.ReadSnapshot(ctx, testSnapshotID(), 2); got == nil {
		t.Fatal("ReadSnapshot(2) = nil, want snapshot to remain")
	}
}

func TestRemoveSnapshots(t *testing.T) {
	repo := NewRepository()
	ctx := context.Background()
	if err := repo.SaveSnapshot(ctx, testRaw(1)); err != nil {
		t.Fatalf("SaveSnapshot(1) error = %v", err)
	}
	if err := repo.SaveSnapshot(ctx, testRaw(2)); err != nil {
		t.Fatalf("SaveSnapshot(2) error = %v", err)
	}

	if err := repo.RemoveSnapshots(ctx, testSnapshotID()); err != nil {
		t.Fatalf("RemoveSnapshots() error = %v", err)
	}

	if got, _ := repo.ReadLatestSnapshot(ctx, testSnapshotID()); got != nil {
		t.Fatalf("ReadLatestSnapshot() = %v, want nil after removal", got)
	}
}
