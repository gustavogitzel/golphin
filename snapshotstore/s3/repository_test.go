package s3

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/snapshotstore"
)

const bucketName = "test-bucket"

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

// fakeVersion is a stored S3 object version.
type fakeVersion struct {
	key       string
	versionID string
	metadata  map[string]string
	data      []byte
}

// fakeS3 is an in-memory S3API.
type fakeS3 struct {
	buckets  map[string]bool
	versions []fakeVersion
	nextID   int
}

func newFakeS3() *fakeS3 {
	return &fakeS3{buckets: map[string]bool{bucketName: true}}
}

func (f *fakeS3) HeadBucket(_ context.Context, params *s3.HeadBucketInput, _ ...func(*s3.Options)) (*s3.HeadBucketOutput, error) {
	if params.Bucket == nil || !f.buckets[*params.Bucket] {
		return nil, fmt.Errorf("bucket %q does not exist", aws.ToString(params.Bucket))
	}
	return &s3.HeadBucketOutput{}, nil
}

func (f *fakeS3) PutObject(_ context.Context, params *s3.PutObjectInput, _ ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	data, err := io.ReadAll(params.Body)
	if err != nil {
		return nil, err
	}
	metadata := make(map[string]string, len(params.Metadata))
	for k, v := range params.Metadata {
		metadata[k] = v
	}
	f.versions = append(f.versions, fakeVersion{
		key:       aws.ToString(params.Key),
		versionID: fmt.Sprintf("id-%d", f.nextID),
		metadata:  metadata,
		data:      data,
	})
	f.nextID++
	return &s3.PutObjectOutput{}, nil
}

func (f *fakeS3) GetObject(_ context.Context, params *s3.GetObjectInput, _ ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	key := aws.ToString(params.Key)
	versionID := aws.ToString(params.VersionId)
	for _, v := range f.versions {
		if v.key == key && v.versionID == versionID {
			return &s3.GetObjectOutput{
				Body:     io.NopCloser(bytes.NewReader(v.data)),
				Metadata: v.metadata,
			}, nil
		}
	}
	return nil, fmt.Errorf("object %q version %q not found", key, versionID)
}

func (f *fakeS3) ListObjectVersions(_ context.Context, params *s3.ListObjectVersionsInput, _ ...func(*s3.Options)) (*s3.ListObjectVersionsOutput, error) {
	prefix := aws.ToString(params.Prefix)
	var versions []types.ObjectVersion
	for _, v := range f.versions {
		if strings.HasPrefix(v.key, prefix) {
			versions = append(versions, types.ObjectVersion{
				Key:       aws.String(v.key),
				VersionId: aws.String(v.versionID),
			})
		}
	}
	return &s3.ListObjectVersionsOutput{Versions: versions}, nil
}

func TestPersistenceMode(t *testing.T) {
	repo := NewRepository(newFakeS3(), bucketName, "")
	if got, want := repo.PersistenceMode(), snapshotstore.AllVersions; got != want {
		t.Fatalf("PersistenceMode() = %v, want %v", got, want)
	}
}

func TestSaveAndReadRoundTrip(t *testing.T) {
	repo := NewRepository(newFakeS3(), bucketName, "")
	ctx := context.Background()

	if err := repo.SaveSnapshot(ctx, testRaw(1)); err != nil {
		t.Fatalf("SaveSnapshot(1) error = %v", err)
	}
	if err := repo.SaveSnapshot(ctx, testRaw(2)); err != nil {
		t.Fatalf("SaveSnapshot(2) error = %v", err)
	}

	got, err := repo.ReadLatestSnapshot(ctx, testSnapshotID())
	if err != nil {
		t.Fatalf("ReadLatestSnapshot() error = %v", err)
	}
	if got == nil {
		t.Fatal("ReadLatestSnapshot() = nil, want snapshot")
	}
	if got.Version != 2 {
		t.Fatalf("ReadLatestSnapshot().Version = %d, want 2", got.Version)
	}
	if string(got.Data) != "data-2" {
		t.Fatalf("ReadLatestSnapshot().Data = %q, want data-2", got.Data)
	}
	if got.Schema != "avro:test:1" {
		t.Fatalf("ReadLatestSnapshot().Schema = %q, want avro:test:1", got.Schema)
	}
	if !got.TakenOn.Equal(testTime) {
		t.Fatalf("ReadLatestSnapshot().TakenOn = %v, want %v", got.TakenOn, testTime)
	}
	if got.SnapshotID != testSnapshotID() {
		t.Fatalf("ReadLatestSnapshot().SnapshotID = %v, want %v", got.SnapshotID, testSnapshotID())
	}

	latest, err := repo.ReadLatestVersion(ctx, testSnapshotID())
	if err != nil {
		t.Fatalf("ReadLatestVersion() error = %v", err)
	}
	if latest != 2 {
		t.Fatalf("ReadLatestVersion() = %d, want 2", latest)
	}
}

func TestReadSnapshotExact(t *testing.T) {
	repo := NewRepository(newFakeS3(), bucketName, "")
	ctx := context.Background()
	for _, v := range []int64{1, 2, 3} {
		if err := repo.SaveSnapshot(ctx, testRaw(v)); err != nil {
			t.Fatalf("SaveSnapshot(%d) error = %v", v, err)
		}
	}

	got, err := repo.ReadSnapshot(ctx, testSnapshotID(), 2)
	if err != nil {
		t.Fatalf("ReadSnapshot() error = %v", err)
	}
	if got == nil || got.Version != 2 {
		t.Fatalf("ReadSnapshot() = %v, want version 2", got)
	}
}

func TestReadSnapshotMissing(t *testing.T) {
	repo := NewRepository(newFakeS3(), bucketName, "")
	if err := repo.SaveSnapshot(context.Background(), testRaw(1)); err != nil {
		t.Fatalf("SaveSnapshot(1) error = %v", err)
	}

	got, err := repo.ReadSnapshot(context.Background(), testSnapshotID(), 99)
	if err != nil {
		t.Fatalf("ReadSnapshot() error = %v", err)
	}
	if got != nil {
		t.Fatalf("ReadSnapshot() = %v, want nil", got)
	}
}

func TestReadLatestSnapshotEmpty(t *testing.T) {
	repo := NewRepository(newFakeS3(), bucketName, "")
	got, err := repo.ReadLatestSnapshot(context.Background(), testSnapshotID())
	if err != nil {
		t.Fatalf("ReadLatestSnapshot() error = %v", err)
	}
	if got != nil {
		t.Fatalf("ReadLatestSnapshot() = %v, want nil", got)
	}
}

func TestReadLatestVersionEmpty(t *testing.T) {
	repo := NewRepository(newFakeS3(), bucketName, "")
	got, err := repo.ReadLatestVersion(context.Background(), testSnapshotID())
	if err != nil {
		t.Fatalf("ReadLatestVersion() error = %v", err)
	}
	if got != golphin.MinVersion {
		t.Fatalf("ReadLatestVersion() = %d, want MinVersion (%d)", got, golphin.MinVersion)
	}
}

func TestReadLatestSnapshotFilters(t *testing.T) {
	repo := NewRepository(newFakeS3(), bucketName, "")
	ctx := context.Background()
	for _, v := range []int64{1, 2, 3} {
		if err := repo.SaveSnapshot(ctx, testRaw(v)); err != nil {
			t.Fatalf("SaveSnapshot(%d) error = %v", v, err)
		}
	}

	after, err := repo.ReadLatestSnapshotAfterVersion(ctx, testSnapshotID(), 1)
	if err != nil {
		t.Fatalf("ReadLatestSnapshotAfterVersion() error = %v", err)
	}
	if after == nil || after.Version != 3 {
		t.Fatalf("ReadLatestSnapshotAfterVersion() = %v, want version 3", after)
	}

	upTo, err := repo.ReadLatestSnapshotUpToVersion(ctx, testSnapshotID(), 2)
	if err != nil {
		t.Fatalf("ReadLatestSnapshotUpToVersion() error = %v", err)
	}
	if upTo == nil || upTo.Version != 2 {
		t.Fatalf("ReadLatestSnapshotUpToVersion() = %v, want version 2", upTo)
	}
}

func TestReadLatestSnapshotFilterEmpty(t *testing.T) {
	repo := NewRepository(newFakeS3(), bucketName, "")
	ctx := context.Background()
	if err := repo.SaveSnapshot(ctx, testRaw(1)); err != nil {
		t.Fatalf("SaveSnapshot(1) error = %v", err)
	}

	after, err := repo.ReadLatestSnapshotAfterVersion(ctx, testSnapshotID(), 5)
	if err != nil {
		t.Fatalf("ReadLatestSnapshotAfterVersion() error = %v", err)
	}
	if after != nil {
		t.Fatalf("ReadLatestSnapshotAfterVersion() = %v, want nil", after)
	}
}

func TestSaveDuplicateReturnsConcurrencyError(t *testing.T) {
	repo := NewRepository(newFakeS3(), bucketName, "")
	ctx := context.Background()

	if err := repo.SaveSnapshot(ctx, testRaw(1)); err != nil {
		t.Fatalf("SaveSnapshot(1) error = %v", err)
	}

	err := repo.SaveSnapshot(ctx, testRaw(1))
	var conc snapshotstore.SnapshotStoreOptimisticConcurrencyError
	if !errors.As(err, &conc) {
		t.Fatalf("expected SnapshotStoreOptimisticConcurrencyError, got %v", err)
	}
	if conc.CurrentVersion != 1 {
		t.Fatalf("CurrentVersion = %d, want 1", conc.CurrentVersion)
	}
	if conc.SnapshotID != testSnapshotID() {
		t.Fatalf("SnapshotID = %v, want %v", conc.SnapshotID, testSnapshotID())
	}
}

func TestReadSnapshotMissingMetadata(t *testing.T) {
	f := newFakeS3()
	f.versions = append(f.versions, fakeVersion{
		key:       testSnapshotID().String(),
		versionID: "id-0",
		metadata:  map[string]string{}, // missing all required keys
		data:      []byte("data-1"),
	})

	repo := NewRepository(f, bucketName, "")
	_, err := repo.ReadLatestSnapshot(context.Background(), testSnapshotID())
	if err == nil {
		t.Fatal("ReadLatestSnapshot() error = nil, want missing metadata error")
	}
	if !strings.Contains(err.Error(), "version") {
		t.Fatalf("ReadLatestSnapshot() error = %v, want missing %q metadata", err, metadataVersion)
	}
}

func TestValidateSchema(t *testing.T) {
	repo := NewRepository(newFakeS3(), bucketName, "")
	if err := repo.ValidateSchema(context.Background()); err != nil {
		t.Fatalf("ValidateSchema() error = %v", err)
	}
}

func TestValidateSchemaMissingBucket(t *testing.T) {
	repo := NewRepository(newFakeS3(), "missing-bucket", "")
	err := repo.ValidateSchema(context.Background())
	if err == nil {
		t.Fatal("ValidateSchema() error = nil, want missing bucket error")
	}
}

func TestRemoveSnapshotNoOp(t *testing.T) {
	repo := NewRepository(newFakeS3(), bucketName, "")
	ctx := context.Background()
	if err := repo.SaveSnapshot(ctx, testRaw(1)); err != nil {
		t.Fatalf("SaveSnapshot(1) error = %v", err)
	}
	if err := repo.RemoveSnapshot(ctx, testSnapshotID(), 1); err != nil {
		t.Fatalf("RemoveSnapshot() error = %v", err)
	}
	if err := repo.RemoveSnapshots(ctx, testSnapshotID()); err != nil {
		t.Fatalf("RemoveSnapshots() error = %v", err)
	}
	// Removal is a no-op, so the snapshot is still readable.
	got, err := repo.ReadLatestSnapshot(ctx, testSnapshotID())
	if err != nil {
		t.Fatalf("ReadLatestSnapshot() error = %v", err)
	}
	if got == nil || got.Version != 1 {
		t.Fatalf("ReadLatestSnapshot() = %v, want version 1", got)
	}
}

func TestObjectKeyWithPrefix(t *testing.T) {
	repo := NewRepository(newFakeS3(), bucketName, "snapshots")
	if got, want := repo.objectKey(testSnapshotID()), "snapshots/test:agg-1"; got != want {
		t.Fatalf("objectKey() = %q, want %q", got, want)
	}
}

func TestObjectKeyWithoutPrefix(t *testing.T) {
	repo := NewRepository(newFakeS3(), bucketName, "")
	if got, want := repo.objectKey(testSnapshotID()), "test:agg-1"; got != want {
		t.Fatalf("objectKey() = %q, want %q", got, want)
	}
}
