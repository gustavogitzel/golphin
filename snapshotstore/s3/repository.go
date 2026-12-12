// Package s3 provides an S3-backed SnapshotRepository.
// The backend stores one S3 object per aggregate snapshot, keyed by
// "{keyPrefix}/{snapshotID}", and relies on S3 object versioning to persist each
// snapshot version. The snapshot fields are carried as S3 object metadata; the
// serialized snapshot bytes are the object body.
package s3

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"io"
	"slices"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/snapshotstore"
)

// S3 object metadata keys carrying the snapshot fields.
const (
	metadataVersion = "version"
	metadataSchema  = "schema"
	metadataTakenOn = "taken_on"
)

// metadataTimeFormat is the fixed serialization format for the taken-on time.
const metadataTimeFormat = time.RFC3339Nano

// Repository is an S3-backed SnapshotRepository.
type Repository struct {
	client     S3API
	bucketName string
	keyPrefix  string
}

// NewRepository builds an S3 snapshot repository for the given bucket and key
// prefix. The prefix may be empty, in which case objects are keyed directly by
// the snapshot id.
func NewRepository(client S3API, bucketName, keyPrefix string) *Repository {
	return &Repository{client: client, bucketName: bucketName, keyPrefix: keyPrefix}
}

// objectKey builds the S3 object key for a snapshot. When the key prefix is
// empty the snapshot id is used verbatim (no leading slash).
func (r *Repository) objectKey(snapshotID golphin.AggregateKey) string {
	if r.keyPrefix == "" {
		return snapshotID.String()
	}
	return r.keyPrefix + "/" + snapshotID.String()
}

// PersistenceMode returns snapshotstore.AllVersions: every snapshot version is
// kept as a separate S3 object version.
func (r *Repository) PersistenceMode() snapshotstore.SnapshotPersistenceMode {
	return snapshotstore.AllVersions
}

// ValidateSchema verifies the backing bucket exists.
func (r *Repository) ValidateSchema(ctx context.Context) error {
	_, err := r.client.HeadBucket(ctx, &s3.HeadBucketInput{
		Bucket: aws.String(r.bucketName),
	})
	return err
}

// SaveSnapshot writes a raw snapshot version. When the snapshot version already
// exists (or is not ahead of the latest), it returns a
// SnapshotStoreOptimisticConcurrencyError carrying the current latest version.
func (r *Repository) SaveSnapshot(ctx context.Context, raw snapshotstore.RawAggregateSnapshot) error {
	latest, err := r.ReadLatestVersion(ctx, raw.SnapshotID)
	if err != nil {
		return err
	}
	if latest >= raw.Version {
		return snapshotstore.SnapshotStoreOptimisticConcurrencyError{
			SnapshotID:     raw.SnapshotID,
			CurrentVersion: latest,
			Cause:          fmt.Errorf("snapshot version %d already exists", raw.Version),
		}
	}

	key := r.objectKey(raw.SnapshotID)
	_, err = r.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:   aws.String(r.bucketName),
		Key:      aws.String(key),
		Body:     bytes.NewReader(raw.Data),
		Metadata: metadataFor(raw),
	})
	return err
}

// ReadSnapshot returns the snapshot at the given version, or nil when absent.
func (r *Repository) ReadSnapshot(ctx context.Context, snapshotID golphin.AggregateKey, version golphin.Version) (*snapshotstore.RawAggregateSnapshot, error) {
	return r.readSnapshot(ctx, snapshotID, func(v golphin.Version) bool { return v == version })
}

// ReadLatestSnapshot returns the highest-version snapshot, or nil when absent.
func (r *Repository) ReadLatestSnapshot(ctx context.Context, snapshotID golphin.AggregateKey) (*snapshotstore.RawAggregateSnapshot, error) {
	return r.readSnapshot(ctx, snapshotID, func(golphin.Version) bool { return true })
}

// ReadLatestSnapshotAfterVersion returns the highest-version snapshot after the
// given version, or nil when absent.
func (r *Repository) ReadLatestSnapshotAfterVersion(ctx context.Context, snapshotID golphin.AggregateKey, version golphin.Version) (*snapshotstore.RawAggregateSnapshot, error) {
	return r.readSnapshot(ctx, snapshotID, func(v golphin.Version) bool { return v > version })
}

// ReadLatestSnapshotUpToVersion returns the highest-version snapshot up to the
// given version, or nil when absent.
func (r *Repository) ReadLatestSnapshotUpToVersion(ctx context.Context, snapshotID golphin.AggregateKey, version golphin.Version) (*snapshotstore.RawAggregateSnapshot, error) {
	return r.readSnapshot(ctx, snapshotID, func(v golphin.Version) bool { return v <= version })
}

// readSnapshot loads all snapshots and returns the highest version matching the
// predicate, or nil when none match.
func (r *Repository) readSnapshot(ctx context.Context, snapshotID golphin.AggregateKey, predicate func(golphin.Version) bool) (*snapshotstore.RawAggregateSnapshot, error) {
	snapshots, err := r.loadSnapshots(ctx, snapshotID)
	if err != nil {
		return nil, err
	}
	var out *snapshotstore.RawAggregateSnapshot
	for i := range snapshots {
		if predicate(snapshots[i].Version) {
			out = &snapshots[i]
		}
	}
	return out, nil
}

// ReadLatestVersion returns the highest persisted snapshot version, or
// golphin.MinVersion when absent.
func (r *Repository) ReadLatestVersion(ctx context.Context, snapshotID golphin.AggregateKey) (golphin.Version, error) {
	snapshots, err := r.loadSnapshots(ctx, snapshotID)
	if err != nil {
		return 0, err
	}
	if len(snapshots) == 0 {
		return golphin.MinVersion, nil
	}
	max := snapshots[0].Version
	for _, s := range snapshots[1:] {
		if s.Version > max {
			max = s.Version
		}
	}
	return max, nil
}

// RemoveSnapshot is a no-op. The S3API used here does not expose per-version
// deletion and snapshot versions are immutable.
func (r *Repository) RemoveSnapshot(ctx context.Context, snapshotID golphin.AggregateKey, version golphin.Version) error {
	return nil
}

// RemoveSnapshots is a no-op for the same reason as RemoveSnapshot.
func (r *Repository) RemoveSnapshots(ctx context.Context, snapshotID golphin.AggregateKey) error {
	return nil
}

// loadSnapshots lists every S3 version of the snapshot object, fetches each
// one's body and metadata, and returns them sorted ascending by snapshot
// version.
func (r *Repository) loadSnapshots(ctx context.Context, snapshotID golphin.AggregateKey) ([]snapshotstore.RawAggregateSnapshot, error) {
	key := r.objectKey(snapshotID)
	versions, err := r.listVersions(ctx, key)
	if err != nil {
		return nil, err
	}
	if len(versions) == 0 {
		return nil, nil
	}

	out := make([]snapshotstore.RawAggregateSnapshot, 0, len(versions))
	for _, v := range versions {
		raw, err := r.getVersion(ctx, snapshotID, key, v.VersionId)
		if err != nil {
			return nil, err
		}
		out = append(out, raw)
	}
	slices.SortFunc(out, func(a, b snapshotstore.RawAggregateSnapshot) int { return cmp.Compare(a.Version, b.Version) })
	return out, nil
}

// listVersions lists the S3 object versions for the exact object key. The
// prefix-based ListObjectVersions may also return sibling keys that share the
// prefix, so results are filtered to the exact key. Delete markers are ignored:
// this repository never deletes snapshot versions.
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

// getVersion fetches a single S3 object version and rebuilds the raw snapshot
// from its body and metadata.
func (r *Repository) getVersion(ctx context.Context, snapshotID golphin.AggregateKey, key string, versionID *string) (snapshotstore.RawAggregateSnapshot, error) {
	out, err := r.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket:    aws.String(r.bucketName),
		Key:       aws.String(key),
		VersionId: versionID,
	})
	if err != nil {
		return snapshotstore.RawAggregateSnapshot{}, err
	}
	defer out.Body.Close()

	data, err := io.ReadAll(out.Body)
	if err != nil {
		return snapshotstore.RawAggregateSnapshot{}, err
	}
	return buildRaw(snapshotID, data, out.Metadata)
}

// metadataFor serializes the snapshot fields into S3 object metadata.
func metadataFor(raw snapshotstore.RawAggregateSnapshot) map[string]string {
	return map[string]string{
		metadataVersion: strconv.FormatInt(raw.Version.ToInt64(), 10),
		metadataSchema:  raw.Schema,
		metadataTakenOn: raw.TakenOn.Format(metadataTimeFormat),
	}
}

// buildRaw rebuilds a RawAggregateSnapshot from the body and metadata returned
// by S3. All metadata keys are required; a missing or malformed value is an
// error.
func buildRaw(snapshotID golphin.AggregateKey, data []byte, metadata map[string]string) (snapshotstore.RawAggregateSnapshot, error) {
	versionStr, err := requiredMetadata(snapshotID, metadata, metadataVersion)
	if err != nil {
		return snapshotstore.RawAggregateSnapshot{}, err
	}
	version, err := strconv.ParseInt(versionStr, 10, 64)
	if err != nil {
		return snapshotstore.RawAggregateSnapshot{}, fmt.Errorf("snapshot %s has invalid metadata %q: %w", snapshotID, metadataVersion, err)
	}

	schema, err := requiredMetadata(snapshotID, metadata, metadataSchema)
	if err != nil {
		return snapshotstore.RawAggregateSnapshot{}, err
	}

	takenOnStr, err := requiredMetadata(snapshotID, metadata, metadataTakenOn)
	if err != nil {
		return snapshotstore.RawAggregateSnapshot{}, err
	}
	takenOn, err := time.Parse(metadataTimeFormat, takenOnStr)
	if err != nil {
		return snapshotstore.RawAggregateSnapshot{}, fmt.Errorf("snapshot %s has invalid metadata %q: %w", snapshotID, metadataTakenOn, err)
	}

	return snapshotstore.RawAggregateSnapshot{
		SnapshotID: snapshotID,
		Version:    golphin.Version(version),
		Schema:     schema,
		Data:       data,
		TakenOn:    takenOn,
	}, nil
}

func requiredMetadata(snapshotID golphin.AggregateKey, metadata map[string]string, key string) (string, error) {
	v, ok := metadata[key]
	if !ok {
		return "", fmt.Errorf("snapshot %s is missing required metadata %q", snapshotID, key)
	}
	return v, nil
}

// Compile-time interface compliance.
var _ snapshotstore.SnapshotRepository = (*Repository)(nil)
