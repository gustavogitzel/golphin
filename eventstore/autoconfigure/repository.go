package autoconfigure

import (
	"context"
	"fmt"

	"github.com/gustavogitzel/golphin/config"
	"github.com/gustavogitzel/golphin/eventstore"
	estoredynamo "github.com/gustavogitzel/golphin/eventstore/dynamo"
	estoreinmemory "github.com/gustavogitzel/golphin/eventstore/inmemory"
	estorepg "github.com/gustavogitzel/golphin/eventstore/postgresql"
	estores3 "github.com/gustavogitzel/golphin/eventstore/s3"
	estorescylla "github.com/gustavogitzel/golphin/eventstore/scylla"
	"github.com/gustavogitzel/golphin/storage"
)

// NewRepository builds the persistence repository for a store registry entry,
// dispatching on the configured persistence backend. Each backend owns its own
// datasource: the PostgreSQL backend consumes the shared pool (db), while the
// S3/DynamoDB/Scylla backends build their own clients internally from their
// per-store config, and the in-memory backend holds everything in memory.
// db is the PostgreSQL datasource (shared pool) and is only used by the r2dbc
// backend; other backends ignore it.
func NewRepository(
	ctx context.Context,
	cfg config.StoreRegistryConfig,
	db storage.Querier,
	ds *storage.Datasources,
) (eventstore.EventStreamRepository, error) {
	switch cfg.Persistence.Backend() {
	case "r2dbc":
		if db == nil {
			return nil, fmt.Errorf("event-store %q: persistence backend r2dbc requires golphin.postgres.url", cfg.ID)
		}
		pg := cfg.Persistence.R2dbc.Postgresql
		if pg.TableName == "" {
			return nil, fmt.Errorf("event-store %q: persistence.r2dbc.postgresql.table-name is required", cfg.ID)
		}
		return estorepg.NewRepository(db, pg.TableName), nil
	case "s3":
		s3cfg := cfg.Persistence.AWS.S3
		if s3cfg == nil {
			return nil, fmt.Errorf("event-store %q: persistence.aws.s3 is required", cfg.ID)
		}
		if s3cfg.BucketName == "" {
			return nil, fmt.Errorf("event-store %q: persistence.aws.s3.bucket-name is required", cfg.ID)
		}
		client, err := storage.NewS3Client(ctx, s3cfg.Region, s3cfg.EndpointOverride)
		if err != nil {
			return nil, fmt.Errorf("event-store %q: persistence.aws.s3: %w", cfg.ID, err)
		}
		return estores3.NewRepository(client, s3cfg.BucketName, s3cfg.KeyPrefix), nil
	case "dynamo":
		dcfg := cfg.Persistence.AWS.Dynamo
		if dcfg == nil {
			return nil, fmt.Errorf("event-store %q: persistence.aws.dynamo is required", cfg.ID)
		}
		if dcfg.TableName == "" {
			return nil, fmt.Errorf("event-store %q: persistence.aws.dynamo.table-name is required", cfg.ID)
		}
		client, err := storage.NewDynamoClient(ctx, dcfg.Region, dcfg.EndpointOverride)
		if err != nil {
			return nil, fmt.Errorf("event-store %q: persistence.aws.dynamo: %w", cfg.ID, err)
		}
		return estoredynamo.NewRepository(client, dcfg.TableName), nil
	case "scylla":
		scfg := cfg.Persistence.Scylla
		if scfg == nil {
			return nil, fmt.Errorf("event-store %q: persistence.scylla is required", cfg.ID)
		}
		if len(scfg.Hosts) == 0 {
			return nil, fmt.Errorf("event-store %q: persistence.scylla.hosts is required", cfg.ID)
		}
		if scfg.TableName == "" {
			return nil, fmt.Errorf("event-store %q: persistence.scylla.table-name is required", cfg.ID)
		}
		session, err := storage.NewScyllaSession(scfg.Hosts, scfg.KeyspaceName)
		if err != nil {
			return nil, fmt.Errorf("event-store %q: persistence.scylla: %w", cfg.ID, err)
		}
		if ds != nil {
			ds.Add(session.Close)
		}
		return estorescylla.NewRepository(session, scfg.TableName), nil
	case "in-memory":
		return estoreinmemory.NewRepository(), nil
	default:
		return nil, fmt.Errorf("event-store %q: persistence backend is required", cfg.ID)
	}
}
