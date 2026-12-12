package s3

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/gustavogitzel/golphin/serialization"
	"github.com/gustavogitzel/golphin/serialization/schemastore"
)

const bucketName = "test-bucket"

func testSchemaID() schemastore.SchemaID {
	return schemastore.SchemaID{
		Encoding:   serialization.JSON,
		Provider:   serialization.AVRO,
		SchemaType: serialization.SchemaType("test"),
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

func TestSaveAndGetRoundTrip(t *testing.T) {
	repo := NewRepository(newFakeS3(), bucketName, "")
	ctx := context.Background()

	err := repo.Save(ctx, testSchemaID(), "1", "{\"type\":\"record\"}")
	if err != nil {
		t.Fatalf("Save() error = %v", err)
	}

	got, err := repo.Get(ctx, testSchemaID(), "1")
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if got != "{\"type\":\"record\"}" {
		t.Fatalf("Get() = %q, want %q", got, "{\"type\":\"record\"}")
	}
}

func TestGetMissing(t *testing.T) {
	repo := NewRepository(newFakeS3(), bucketName, "")
	got, err := repo.Get(context.Background(), testSchemaID(), "99")
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if got != "" {
		t.Fatalf("Get() = %q, want empty", got)
	}
}

func TestSaveDuplicateReturnsConcurrencyError(t *testing.T) {
	repo := NewRepository(newFakeS3(), bucketName, "")
	ctx := context.Background()

	if err := repo.Save(ctx, testSchemaID(), "1", "def-1"); err != nil {
		t.Fatalf("Save(1) error = %v", err)
	}

	err := repo.Save(ctx, testSchemaID(), "1", "def-1")
	var conc schemastore.SchemaConcurrencyError
	if !errors.As(err, &conc) {
		t.Fatalf("expected SchemaConcurrencyError, got %v", err)
	}
	if conc.ID != testSchemaID() {
		t.Fatalf("ID = %v, want %v", conc.ID, testSchemaID())
	}
	if conc.Version != "1" {
		t.Fatalf("Version = %q, want %q", conc.Version, "1")
	}
	if conc.RegisteredSchemaDefinition != "def-1" {
		t.Fatalf("RegisteredSchemaDefinition = %q, want %q", conc.RegisteredSchemaDefinition, "def-1")
	}
}

func TestSaveMultipleVersions(t *testing.T) {
	repo := NewRepository(newFakeS3(), bucketName, "")
	ctx := context.Background()

	if err := repo.Save(ctx, testSchemaID(), "1", "def-1"); err != nil {
		t.Fatalf("Save(1) error = %v", err)
	}
	if err := repo.Save(ctx, testSchemaID(), "2", "def-2"); err != nil {
		t.Fatalf("Save(2) error = %v", err)
	}

	got, err := repo.ListVersions(ctx, testSchemaID())
	if err != nil {
		t.Fatalf("ListVersions() error = %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("ListVersions() = %d entries, want 2", len(got))
	}
	if got["1"] != "def-1" || got["2"] != "def-2" {
		t.Fatalf("ListVersions() = %v, want def-1 and def-2", got)
	}
}

func TestListVersionsEmpty(t *testing.T) {
	repo := NewRepository(newFakeS3(), bucketName, "")
	got, err := repo.ListVersions(context.Background(), testSchemaID())
	if err != nil {
		t.Fatalf("ListVersions() error = %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("ListVersions() = %v, want empty", got)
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
	repo := NewRepository(newFakeS3(), bucketName, "schemas")
	if got, want := repo.objectKey(testSchemaID()), "schemas/json:avro:test"; got != want {
		t.Fatalf("objectKey() = %q, want %q", got, want)
	}
}

func TestObjectKeyWithoutPrefix(t *testing.T) {
	repo := NewRepository(newFakeS3(), bucketName, "")
	if got, want := repo.objectKey(testSchemaID()), "json:avro:test"; got != want {
		t.Fatalf("objectKey() = %q, want %q", got, want)
	}
}
