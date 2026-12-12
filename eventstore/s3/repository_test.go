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
	"github.com/gustavogitzel/golphin/eventstore"
)

const bucketName = "test-bucket"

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

func TestAppendAndReadRoundTrip(t *testing.T) {
	repo := NewRepository(newFakeS3(), bucketName, "")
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
	if !got[0].FirstEventOccurredOn.Equal(testTime) || !got[0].LastEventOccurredOn.Equal(testTime) {
		t.Fatalf("ReadStream() times = %v, %v; want %v", got[0].FirstEventOccurredOn, got[0].LastEventOccurredOn, testTime)
	}
	if got[0].Schema != "avro:test:1" || got[0].TotalEvents != 1 {
		t.Fatalf("ReadStream() schema/total = %q/%d; want avro:test:1/1", got[0].Schema, got[0].TotalEvents)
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

func TestReadLatestVersionEmpty(t *testing.T) {
	repo := NewRepository(newFakeS3(), bucketName, "")
	got, err := repo.ReadLatestVersion(context.Background(), testStreamID())
	if err != nil {
		t.Fatalf("ReadLatestVersion() error = %v", err)
	}
	if got != golphin.MinVersion {
		t.Fatalf("ReadLatestVersion() = %d, want MinVersion (%d)", got, golphin.MinVersion)
	}
}

func TestReadStreamEmpty(t *testing.T) {
	repo := NewRepository(newFakeS3(), bucketName, "")
	got, err := repo.ReadStream(context.Background(), testStreamID())
	if err != nil {
		t.Fatalf("ReadStream() error = %v", err)
	}
	if got != nil {
		t.Fatalf("ReadStream() = %v, want nil", got)
	}
}

func TestReadStreamFilters(t *testing.T) {
	repo := NewRepository(newFakeS3(), bucketName, "")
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
	repo := NewRepository(newFakeS3(), bucketName, "")
	got, err := repo.ReadStreamRange(context.Background(), testStreamID(), golphin.NewVersionRange(3, 2))
	if err != nil {
		t.Fatalf("ReadStreamRange() error = %v", err)
	}
	if got != nil {
		t.Fatalf("ReadStreamRange() = %v, want nil", got)
	}
}

func TestAppendDuplicateReturnsConcurrencyError(t *testing.T) {
	repo := NewRepository(newFakeS3(), bucketName, "")
	ctx := context.Background()

	if err := repo.AppendToStream(ctx, testRaw(1)); err != nil {
		t.Fatalf("AppendToStream(1) error = %v", err)
	}

	err := repo.AppendToStream(ctx, testRaw(1))
	var conc eventstore.EventStoreOptimisticConcurrencyError
	if !errors.As(err, &conc) {
		t.Fatalf("expected EventStoreOptimisticConcurrencyError, got %v", err)
	}
	if conc.CurrentVersion != 1 {
		t.Fatalf("CurrentVersion = %d, want 1", conc.CurrentVersion)
	}
	if conc.StreamID != testStreamID() {
		t.Fatalf("StreamID = %v, want %v", conc.StreamID, testStreamID())
	}
}

func TestReadStreamMissingMetadata(t *testing.T) {
	f := newFakeS3()
	f.versions = append(f.versions, fakeVersion{
		key:       testStreamID().String(),
		versionID: "id-0",
		metadata:  map[string]string{}, // missing all required keys
		data:      []byte("data-1"),
	})

	repo := NewRepository(f, bucketName, "")
	_, err := repo.ReadStream(context.Background(), testStreamID())
	if err == nil {
		t.Fatal("ReadStream() error = nil, want missing metadata error")
	}
	if !strings.Contains(err.Error(), "version") {
		t.Fatalf("ReadStream() error = %v, want missing %q metadata", err, metadataVersion)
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

func TestObjectKeyWithPrefix(t *testing.T) {
	repo := NewRepository(newFakeS3(), bucketName, "events")
	if got, want := repo.objectKey(testStreamID()), "events/test:agg-1"; got != want {
		t.Fatalf("objectKey() = %q, want %q", got, want)
	}
}

func TestObjectKeyWithoutPrefix(t *testing.T) {
	repo := NewRepository(newFakeS3(), bucketName, "")
	if got, want := repo.objectKey(testStreamID()), "test:agg-1"; got != want {
		t.Fatalf("objectKey() = %q, want %q", got, want)
	}
}

func versions(rs []eventstore.RawEventStreamVersion) []golphin.Version {
	out := make([]golphin.Version, len(rs))
	for i, r := range rs {
		out[i] = r.Version
	}
	return out
}
