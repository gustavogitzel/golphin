package eventstore

import (
	"context"

	"github.com/gustavogitzel/golphin"
)

// EventStreamRepository is the persistence port of the event store. Concrete
// backends (PostgreSQL, Scylla, DynamoDB, S3, in-memory) implement it.
type EventStreamRepository interface {
	ValidateSchema(ctx context.Context) error
	AppendToStream(ctx context.Context, esv RawEventStreamVersion) error
	ReadLatestVersion(ctx context.Context, streamID golphin.AggregateKey) (golphin.Version, error)
	ReadStream(ctx context.Context, streamID golphin.AggregateKey) ([]RawEventStreamVersion, error)
	ReadStreamAfterVersion(ctx context.Context, streamID golphin.AggregateKey, version golphin.Version) ([]RawEventStreamVersion, error)
	ReadStreamUpToVersion(ctx context.Context, streamID golphin.AggregateKey, version golphin.Version) ([]RawEventStreamVersion, error)
	ReadStreamRange(ctx context.Context, streamID golphin.AggregateKey, r golphin.VersionRange) ([]RawEventStreamVersion, error)
}
