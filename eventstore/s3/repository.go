// Package s3 provides an S3-backed EventStreamRepository.
// The backend stores one S3 object per stream, keyed by
// "{keyPrefix}/{streamID}", and relies on S3 object versioning to persist each
// stream version. The stream fields are carried as S3 object metadata; the
// serialized event bytes are the object body.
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
	"github.com/gustavogitzel/golphin/eventstore"
)

// S3 object metadata keys carrying the stream fields.
const (
	metadataVersion              = "version"
	metadataSchema               = "schema"
	metadataTotalEvents          = "total_events"
	metadataFirstEventOccurredOn = "first_event_occurred_on"
	metadataLastEventOccurredOn  = "last_event_occurred_on"
)

// metadataTimeFormat is the fixed serialization format for the occurrence times.
const metadataTimeFormat = time.RFC3339Nano

// Repository is an S3-backed EventStreamRepository.
type Repository struct {
	client     S3API
	bucketName string
	keyPrefix  string
}

// NewRepository builds an S3 event stream repository for the given bucket and
// key prefix. The prefix may be empty, in which case objects are keyed directly
// by the stream id.
func NewRepository(client S3API, bucketName, keyPrefix string) *Repository {
	return &Repository{client: client, bucketName: bucketName, keyPrefix: keyPrefix}
}

// objectKey builds the S3 object key for a stream. When the key prefix is empty
// the stream id is used verbatim (no leading slash).
func (r *Repository) objectKey(streamID golphin.AggregateKey) string {
	if r.keyPrefix == "" {
		return streamID.String()
	}
	return r.keyPrefix + "/" + streamID.String()
}

// ValidateSchema verifies the backing bucket exists.
func (r *Repository) ValidateSchema(ctx context.Context) error {
	_, err := r.client.HeadBucket(ctx, &s3.HeadBucketInput{
		Bucket: aws.String(r.bucketName),
	})
	return err
}

// AppendToStream writes a raw stream version. When the stream version already
// exists, it returns an EventStoreOptimisticConcurrencyError carrying the
// current latest version.
func (r *Repository) AppendToStream(ctx context.Context, raw eventstore.RawEventStreamVersion) error {
	latest, err := r.ReadLatestVersion(ctx, raw.StreamID)
	if err != nil {
		return err
	}
	if latest >= raw.Version {
		return eventstore.EventStoreOptimisticConcurrencyError{
			StreamID:       raw.StreamID,
			CurrentVersion: latest,
			Cause:          fmt.Errorf("stream version %d already exists", raw.Version),
		}
	}

	key := r.objectKey(raw.StreamID)
	_, err = r.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:   aws.String(r.bucketName),
		Key:      aws.String(key),
		Body:     bytes.NewReader(raw.Data),
		Metadata: metadataFor(raw),
	})
	return err
}

// ReadLatestVersion returns the highest version persisted for the stream, or
// golphin.MinVersion when the stream is empty.
func (r *Repository) ReadLatestVersion(ctx context.Context, streamID golphin.AggregateKey) (golphin.Version, error) {
	raws, err := r.loadStreamVersions(ctx, streamID)
	if err != nil {
		return 0, err
	}
	if len(raws) == 0 {
		return golphin.MinVersion, nil
	}
	max := raws[0].Version
	for _, raw := range raws[1:] {
		if raw.Version > max {
			max = raw.Version
		}
	}
	return max, nil
}

// ReadStream returns the full stream in ascending version order.
func (r *Repository) ReadStream(ctx context.Context, streamID golphin.AggregateKey) ([]eventstore.RawEventStreamVersion, error) {
	return r.loadStreamVersions(ctx, streamID)
}

// ReadStreamAfterVersion returns the stream versions after the given version.
func (r *Repository) ReadStreamAfterVersion(ctx context.Context, streamID golphin.AggregateKey, version golphin.Version) ([]eventstore.RawEventStreamVersion, error) {
	return r.readStream(ctx, streamID, func(v golphin.Version) bool { return v > version })
}

// ReadStreamUpToVersion returns the stream versions up to the given version.
func (r *Repository) ReadStreamUpToVersion(ctx context.Context, streamID golphin.AggregateKey, version golphin.Version) ([]eventstore.RawEventStreamVersion, error) {
	return r.readStream(ctx, streamID, func(v golphin.Version) bool { return v <= version })
}

// ReadStreamRange returns the stream versions in the given inclusive range.
func (r *Repository) ReadStreamRange(ctx context.Context, streamID golphin.AggregateKey, rng golphin.VersionRange) ([]eventstore.RawEventStreamVersion, error) {
	if rng.IsEmpty() {
		return nil, nil
	}
	return r.readStream(ctx, streamID, func(v golphin.Version) bool { return v >= rng.Start() && v <= rng.End() })
}

// readStream loads the stream and keeps the versions matching predicate.
func (r *Repository) readStream(ctx context.Context, streamID golphin.AggregateKey, predicate func(golphin.Version) bool) ([]eventstore.RawEventStreamVersion, error) {
	raws, err := r.loadStreamVersions(ctx, streamID)
	if err != nil {
		return nil, err
	}
	var out []eventstore.RawEventStreamVersion
	for _, raw := range raws {
		if predicate(raw.Version) {
			out = append(out, raw)
		}
	}
	return out, nil
}

// loadStreamVersions lists every S3 version of the stream object, fetches each
// one's body and metadata, and returns them sorted ascending by stream version.
func (r *Repository) loadStreamVersions(ctx context.Context, streamID golphin.AggregateKey) ([]eventstore.RawEventStreamVersion, error) {
	key := r.objectKey(streamID)
	versions, err := r.listVersions(ctx, key)
	if err != nil {
		return nil, err
	}
	if len(versions) == 0 {
		return nil, nil
	}

	out := make([]eventstore.RawEventStreamVersion, 0, len(versions))
	for _, v := range versions {
		raw, err := r.getVersion(ctx, streamID, key, v.VersionId)
		if err != nil {
			return nil, err
		}
		out = append(out, raw)
	}
	slices.SortFunc(out, func(a, b eventstore.RawEventStreamVersion) int { return cmp.Compare(a.Version, b.Version) })
	return out, nil
}

// listVersions lists the S3 object versions for the exact object key. The
// prefix-based ListObjectVersions may also return sibling keys that share the
// prefix, so results are filtered to the exact key. Delete markers are ignored:
// this repository never deletes stream versions.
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

// getVersion fetches a single S3 object version and rebuilds the raw stream
// version from its body and metadata.
func (r *Repository) getVersion(ctx context.Context, streamID golphin.AggregateKey, key string, versionID *string) (eventstore.RawEventStreamVersion, error) {
	out, err := r.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket:    aws.String(r.bucketName),
		Key:       aws.String(key),
		VersionId: versionID,
	})
	if err != nil {
		return eventstore.RawEventStreamVersion{}, err
	}
	defer out.Body.Close()

	data, err := io.ReadAll(out.Body)
	if err != nil {
		return eventstore.RawEventStreamVersion{}, err
	}
	return buildRaw(streamID, data, out.Metadata)
}

// metadataFor serializes the stream fields into S3 object metadata.
func metadataFor(raw eventstore.RawEventStreamVersion) map[string]string {
	return map[string]string{
		metadataVersion:              strconv.FormatInt(raw.Version.ToInt64(), 10),
		metadataSchema:               raw.Schema,
		metadataTotalEvents:          strconv.Itoa(raw.TotalEvents),
		metadataFirstEventOccurredOn: raw.FirstEventOccurredOn.Format(metadataTimeFormat),
		metadataLastEventOccurredOn:  raw.LastEventOccurredOn.Format(metadataTimeFormat),
	}
}

// buildRaw rebuilds a RawEventStreamVersion from the body and metadata returned
// by S3. All metadata keys are required; a missing or malformed value is an
// error.
func buildRaw(streamID golphin.AggregateKey, data []byte, metadata map[string]string) (eventstore.RawEventStreamVersion, error) {
	versionStr, err := requiredMetadata(streamID, metadata, metadataVersion)
	if err != nil {
		return eventstore.RawEventStreamVersion{}, err
	}
	version, err := strconv.ParseInt(versionStr, 10, 64)
	if err != nil {
		return eventstore.RawEventStreamVersion{}, fmt.Errorf("event stream %s has invalid metadata %q: %w", streamID, metadataVersion, err)
	}

	schema, err := requiredMetadata(streamID, metadata, metadataSchema)
	if err != nil {
		return eventstore.RawEventStreamVersion{}, err
	}

	totalStr, err := requiredMetadata(streamID, metadata, metadataTotalEvents)
	if err != nil {
		return eventstore.RawEventStreamVersion{}, err
	}
	total, err := strconv.Atoi(totalStr)
	if err != nil {
		return eventstore.RawEventStreamVersion{}, fmt.Errorf("event stream %s has invalid metadata %q: %w", streamID, metadataTotalEvents, err)
	}

	firstStr, err := requiredMetadata(streamID, metadata, metadataFirstEventOccurredOn)
	if err != nil {
		return eventstore.RawEventStreamVersion{}, err
	}
	first, err := time.Parse(metadataTimeFormat, firstStr)
	if err != nil {
		return eventstore.RawEventStreamVersion{}, fmt.Errorf("event stream %s has invalid metadata %q: %w", streamID, metadataFirstEventOccurredOn, err)
	}

	lastStr, err := requiredMetadata(streamID, metadata, metadataLastEventOccurredOn)
	if err != nil {
		return eventstore.RawEventStreamVersion{}, err
	}
	last, err := time.Parse(metadataTimeFormat, lastStr)
	if err != nil {
		return eventstore.RawEventStreamVersion{}, fmt.Errorf("event stream %s has invalid metadata %q: %w", streamID, metadataLastEventOccurredOn, err)
	}

	return eventstore.RawEventStreamVersion{
		StreamID:             streamID,
		Version:              golphin.Version(version),
		Schema:               schema,
		Data:                 data,
		TotalEvents:          total,
		FirstEventOccurredOn: first,
		LastEventOccurredOn:  last,
	}, nil
}

func requiredMetadata(streamID golphin.AggregateKey, metadata map[string]string, key string) (string, error) {
	v, ok := metadata[key]
	if !ok {
		return "", fmt.Errorf("event stream %s is missing required metadata %q", streamID, key)
	}
	return v, nil
}

// Compile-time interface compliance.
var _ eventstore.EventStreamRepository = (*Repository)(nil)
