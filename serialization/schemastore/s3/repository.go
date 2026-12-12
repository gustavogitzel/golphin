// Package s3 provides an S3-backed SchemaRepository.
// The backend stores one S3 object per schema id, keyed by
// "{keyPrefix}/{schemaID}", and relies on S3 object versioning to persist each
// schema version. The schema version is carried as S3 object metadata; the
// schema definition is the object body.
package s3

import (
	"bytes"
	"context"
	"fmt"
	"io"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/gustavogitzel/golphin/serialization"
	"github.com/gustavogitzel/golphin/serialization/schemastore"
)

// metadataVersion is the S3 object metadata key carrying the schema version.
const metadataVersion = "version"

// Repository is an S3-backed SchemaRepository.
type Repository struct {
	client     S3API
	bucketName string
	keyPrefix  string
}

// NewRepository builds an S3 schema repository for the given bucket and key
// prefix. The prefix may be empty, in which case objects are keyed directly by
// the schema id.
func NewRepository(client S3API, bucketName, keyPrefix string) *Repository {
	return &Repository{client: client, bucketName: bucketName, keyPrefix: keyPrefix}
}

// objectKey builds the S3 object key for a schema. When the key prefix is empty
// the schema id is used verbatim (no leading slash).
func (r *Repository) objectKey(id schemastore.SchemaID) string {
	if r.keyPrefix == "" {
		return id.String()
	}
	return r.keyPrefix + "/" + id.String()
}

// ValidateSchema verifies the backing bucket exists.
func (r *Repository) ValidateSchema(ctx context.Context) error {
	_, err := r.client.HeadBucket(ctx, &s3.HeadBucketInput{
		Bucket: aws.String(r.bucketName),
	})
	return err
}

// Save registers a schema definition under id+version. A concurrent write of
// the same id+version surfaces as a SchemaConcurrencyError carrying the
// already-registered definition.
func (r *Repository) Save(ctx context.Context, id schemastore.SchemaID, version serialization.SchemaVersion, definition serialization.SchemaDefinition) error {
	registered, err := r.Get(ctx, id, version)
	if err != nil {
		return err
	}
	if registered != "" {
		return schemastore.SchemaConcurrencyError{
			ID:                         id,
			Version:                    version,
			RegisteredSchemaDefinition: registered,
		}
	}

	key := r.objectKey(id)
	_, err = r.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(r.bucketName),
		Key:    aws.String(key),
		Body:   bytes.NewReader([]byte(definition)),
		Metadata: map[string]string{
			metadataVersion: string(version),
		},
	})
	return err
}

// Get returns the schema definition for id+version. A missing schema is
// represented by an empty definition and a nil error.
func (r *Repository) Get(ctx context.Context, id schemastore.SchemaID, version serialization.SchemaVersion) (serialization.SchemaDefinition, error) {
	versions, err := r.loadVersions(ctx, id)
	if err != nil {
		return "", err
	}
	return versions[version], nil
}

// ListVersions returns all registered versions of a schema id.
func (r *Repository) ListVersions(ctx context.Context, id schemastore.SchemaID) (map[serialization.SchemaVersion]serialization.SchemaDefinition, error) {
	return r.loadVersions(ctx, id)
}

// loadVersions lists every S3 version of the schema object, fetches each one's
// body and metadata, and returns them keyed by schema version.
func (r *Repository) loadVersions(ctx context.Context, id schemastore.SchemaID) (map[serialization.SchemaVersion]serialization.SchemaDefinition, error) {
	key := r.objectKey(id)
	versions, err := r.listVersions(ctx, key)
	if err != nil {
		return nil, err
	}

	out := make(map[serialization.SchemaVersion]serialization.SchemaDefinition, len(versions))
	for _, v := range versions {
		version, definition, err := r.getVersion(ctx, key, v.VersionId)
		if err != nil {
			return nil, err
		}
		out[version] = definition
	}
	return out, nil
}

// listVersions lists the S3 object versions for the exact object key. The
// prefix-based ListObjectVersions may also return sibling keys that share the
// prefix, so results are filtered to the exact key. Delete markers are ignored:
// this repository never deletes schema versions.
func (r *Repository) listVersions(ctx context.Context, key string) ([]types.ObjectVersion, error) {
	out, err := r.client.ListObjectVersions(ctx, &s3.ListObjectVersionsInput{
		Bucket: aws.String(r.bucketName),
		Prefix: aws.String(key),
	})
	if err != nil {
		return nil, err
	}
	var versions []types.ObjectVersion
	for _, v := range out.Versions {
		if v.Key != nil && *v.Key == key && v.VersionId != nil {
			versions = append(versions, v)
		}
	}
	return versions, nil
}

// getVersion fetches a single S3 object version and returns its schema version
// and definition.
func (r *Repository) getVersion(ctx context.Context, key string, versionID *string) (serialization.SchemaVersion, serialization.SchemaDefinition, error) {
	out, err := r.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket:    aws.String(r.bucketName),
		Key:       aws.String(key),
		VersionId: versionID,
	})
	if err != nil {
		return "", "", err
	}
	defer out.Body.Close()

	data, err := io.ReadAll(out.Body)
	if err != nil {
		return "", "", err
	}
	version, ok := out.Metadata[metadataVersion]
	if !ok {
		return "", "", fmt.Errorf("schema is missing required metadata %q", metadataVersion)
	}
	return serialization.SchemaVersion(version), serialization.SchemaDefinition(data), nil
}

// Compile-time interface compliance.
var _ schemastore.SchemaRepository = (*Repository)(nil)
