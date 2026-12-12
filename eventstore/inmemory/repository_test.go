package inmemory

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventstore"
)

var testTime = time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)

func testStreamID() golphin.AggregateKey {
	return golphin.AggregateKey{AggregateType: "test", AggregateID: "agg-1"}
}

func testRaw(version int64) eventstore.RawEventStreamVersion {
	return eventstore.RawEventStreamVersion{
		StreamID:             testStreamID(),
		Version:              golphin.Version(version),
		Schema:               "avro:test:1",
		Data:                 []byte(fmt.Sprintf("data-%d", version)),
		TotalEvents:          1,
		FirstEventOccurredOn: testTime,
		LastEventOccurredOn:  testTime,
	}
}

func versions(rs []eventstore.RawEventStreamVersion) []golphin.Version {
	out := make([]golphin.Version, len(rs))
	for i, r := range rs {
		out[i] = r.Version
	}
	return out
}

func TestValidateSchema(t *testing.T) {
	repo := NewRepository()
	if err := repo.ValidateSchema(context.Background()); err != nil {
		t.Fatalf("ValidateSchema() error = %v, want nil", err)
	}
}

func TestAppendAndReadRoundTrip(t *testing.T) {
	repo := NewRepository()
	ctx := context.Background()

	if err := repo.AppendToStream(ctx, testRaw(1)); err != nil {
		t.Fatalf("AppendToStream(1) error = %v", err)
	}
	if err := repo.AppendToStream(ctx, testRaw(2)); err != nil {
		t.Fatalf("AppendToStream(2) error = %v", err)
	}

	got, err := repo.ReadStream(ctx, testStreamID())
	if err != nil {
		t.Fatalf("ReadStream() error = %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("ReadStream() = %d versions, want 2", len(got))
	}
	if got[0].Version != 1 || got[1].Version != 2 {
		t.Fatalf("ReadStream() versions = %d, %d; want 1, 2", got[0].Version, got[1].Version)
	}
	if string(got[0].Data) != "data-1" || string(got[1].Data) != "data-2" {
		t.Fatalf("ReadStream() data = %q, %q; want data-1, data-2", got[0].Data, got[1].Data)
	}
	if got[0].Schema != "avro:test:1" || got[0].TotalEvents != 1 {
		t.Fatalf("ReadStream() schema/total = %q/%d; want avro:test:1/1", got[0].Schema, got[0].TotalEvents)
	}
	if !got[0].FirstEventOccurredOn.Equal(testTime) || !got[0].LastEventOccurredOn.Equal(testTime) {
		t.Fatalf("ReadStream() times = %v, %v; want %v", got[0].FirstEventOccurredOn, got[0].LastEventOccurredOn, testTime)
	}
	if got[0].StreamID != testStreamID() {
		t.Fatalf("ReadStream() streamId = %v, want %v", got[0].StreamID, testStreamID())
	}

	latest, err := repo.ReadLatestVersion(ctx, testStreamID())
	if err != nil {
		t.Fatalf("ReadLatestVersion() error = %v", err)
	}
	if latest != 2 {
		t.Fatalf("ReadLatestVersion() = %d, want 2", latest)
	}
}

func TestAppendOutOfOrderKeepsSorted(t *testing.T) {
	repo := NewRepository()
	ctx := context.Background()

	for _, v := range []int64{3, 1, 2} {
		if err := repo.AppendToStream(ctx, testRaw(v)); err != nil {
			t.Fatalf("AppendToStream(%d) error = %v", v, err)
		}
	}

	got, err := repo.ReadStream(ctx, testStreamID())
	if err != nil {
		t.Fatalf("ReadStream() error = %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("ReadStream() = %d versions, want 3", len(got))
	}
	if got[0].Version != 1 || got[1].Version != 2 || got[2].Version != 3 {
		t.Fatalf("ReadStream() versions = %v, want [1 2 3]", versions(got))
	}
}

func TestReadLatestVersionEmpty(t *testing.T) {
	repo := NewRepository()
	got, err := repo.ReadLatestVersion(context.Background(), testStreamID())
	if err != nil {
		t.Fatalf("ReadLatestVersion() error = %v", err)
	}
	if got != golphin.MinVersion {
		t.Fatalf("ReadLatestVersion() = %d, want MinVersion (%d)", got, golphin.MinVersion)
	}
}

func TestReadStreamEmpty(t *testing.T) {
	repo := NewRepository()
	got, err := repo.ReadStream(context.Background(), testStreamID())
	if err != nil {
		t.Fatalf("ReadStream() error = %v", err)
	}
	if got != nil {
		t.Fatalf("ReadStream() = %v, want nil", got)
	}
}

func TestReadStreamFilters(t *testing.T) {
	repo := NewRepository()
	ctx := context.Background()
	for _, v := range []int64{1, 2, 3} {
		if err := repo.AppendToStream(ctx, testRaw(v)); err != nil {
			t.Fatalf("AppendToStream(%d) error = %v", v, err)
		}
	}

	after, err := repo.ReadStreamAfterVersion(ctx, testStreamID(), 1)
	if err != nil {
		t.Fatalf("ReadStreamAfterVersion() error = %v", err)
	}
	if len(after) != 2 || after[0].Version != 2 || after[1].Version != 3 {
		t.Fatalf("ReadStreamAfterVersion() = %v, want versions 2, 3", versions(after))
	}

	upTo, err := repo.ReadStreamUpToVersion(ctx, testStreamID(), 2)
	if err != nil {
		t.Fatalf("ReadStreamUpToVersion() error = %v", err)
	}
	if len(upTo) != 2 || upTo[0].Version != 1 || upTo[1].Version != 2 {
		t.Fatalf("ReadStreamUpToVersion() = %v, want versions 1, 2", versions(upTo))
	}

	rng, err := repo.ReadStreamRange(ctx, testStreamID(), golphin.NewVersionRange(2, 3))
	if err != nil {
		t.Fatalf("ReadStreamRange() error = %v", err)
	}
	if len(rng) != 2 || rng[0].Version != 2 || rng[1].Version != 3 {
		t.Fatalf("ReadStreamRange() = %v, want versions 2, 3", versions(rng))
	}
}

func TestReadStreamRangeEmpty(t *testing.T) {
	repo := NewRepository()
	ctx := context.Background()
	if err := repo.AppendToStream(ctx, testRaw(1)); err != nil {
		t.Fatalf("AppendToStream(1) error = %v", err)
	}

	got, err := repo.ReadStreamRange(ctx, testStreamID(), golphin.NewVersionRange(3, 2))
	if err != nil {
		t.Fatalf("ReadStreamRange() error = %v", err)
	}
	if got != nil {
		t.Fatalf("ReadStreamRange() = %v, want nil", got)
	}
}

func TestAppendDuplicateReturnsConcurrencyError(t *testing.T) {
	repo := NewRepository()
	ctx := context.Background()

	if err := repo.AppendToStream(ctx, testRaw(1)); err != nil {
		t.Fatalf("AppendToStream(1) error = %v", err)
	}
	if err := repo.AppendToStream(ctx, testRaw(2)); err != nil {
		t.Fatalf("AppendToStream(2) error = %v", err)
	}

	err := repo.AppendToStream(ctx, testRaw(1))
	var conc eventstore.EventStoreOptimisticConcurrencyError
	if !errors.As(err, &conc) {
		t.Fatalf("expected EventStoreOptimisticConcurrencyError, got %v", err)
	}
	if conc.CurrentVersion != 2 {
		t.Fatalf("CurrentVersion = %d, want 2", conc.CurrentVersion)
	}
	if conc.StreamID != testStreamID() {
		t.Fatalf("StreamID = %v, want %v", conc.StreamID, testStreamID())
	}
}

func TestReadStreamReturnsCopy(t *testing.T) {
	repo := NewRepository()
	ctx := context.Background()
	if err := repo.AppendToStream(ctx, testRaw(1)); err != nil {
		t.Fatalf("AppendToStream(1) error = %v", err)
	}

	got, err := repo.ReadStream(ctx, testStreamID())
	if err != nil {
		t.Fatalf("ReadStream() error = %v", err)
	}
	got[0].Version = 99

	again, err := repo.ReadStream(ctx, testStreamID())
	if err != nil {
		t.Fatalf("ReadStream() error = %v", err)
	}
	if again[0].Version != 1 {
		t.Fatalf("ReadStream() version = %d after mutation, want 1", again[0].Version)
	}
}
