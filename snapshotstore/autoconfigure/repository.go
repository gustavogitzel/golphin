package autoconfigure

import (
	"context"
	"fmt"

	"github.com/gustavogitzel/golphin/config"
	"github.com/gustavogitzel/golphin/snapshotstore"
	snapdynamo "github.com/gustavogitzel/golphin/snapshotstore/dynamo"
	snapinmemory "github.com/gustavogitzel/golphin/snapshotstore/inmemory"
	snappg "github.com/gustavogitzel/golphin/snapshotstore/postgresql"
	snaps3 "github.com/gustavogitzel/golphin/snapshotstore/s3"
	snapscylla "github.com/gustavogitzel/golphin/snapshotstore/scylla"
	"github.com/gustavogitzel/golphin/storage"
)

// NewRepository builds the persistence repository for a snapshot store registry
// entry, dispatching on the configured persistence backend. Each backend owns
// its own datasource: the PostgreSQL backend consumes the shared pool (db),
// while the S3/DynamoDB/Scylla backends build their own clients internally from
// their per-store config, and the in-memory backend holds everything in memory.
// db is the PostgreSQL datasource (shared pool) and is only used by the r2dbc
// backend; other backends ignore it.
func NewRepository(
	ctx context.Context,
	cfg config.StoreRegistryConfig,
	db storage.Querier,
	ds *storage.Datasources,
) (snapshotstore.SnapshotRepository, error) {
	switch cfg.Persistence.Backend() {
	case "r2dbc":
		if db == nil {
			return nil, fmt.Errorf("snapshot-store %q: persistence backend r2dbc requires golphin.postgres.url", cfg.ID)
		}
		pg := cfg.Persistence.R2dbc.Postgresql
		if pg.TableName == "" {
			return nil, fmt.Errorf("snapshot-store %q: persistence.r2dbc.postgresql.table-name is required", cfg.ID)
		}
		mode, err := persistenceMode(cfg)
		if err != nil {
			return nil, err
		}
		return snappg.NewRepository(db, pg.TableName, mode), nil
	case "s3":
		s3cfg := cfg.Persistence.AWS.S3
		if s3cfg == nil {
			return nil, fmt.Errorf("snapshot-store %q: persistence.aws.s3 is required", cfg.ID)
		}
		if s3cfg.BucketName == "" {
			return nil, fmt.Errorf("snapshot-store %q: persistence.aws.s3.bucket-name is required", cfg.ID)
		}
		client, err := storage.NewS3Client(ctx, s3cfg.Region, s3cfg.EndpointOverride)
		if err != nil {
			return nil, fmt.Errorf("snapshot-store %q: persistence.aws.s3: %w", cfg.ID, err)
		}
		return snaps3.NewRepository(client, s3cfg.BucketName, s3cfg.KeyPrefix), nil
	case "dynamo":
		dcfg := cfg.Persistence.AWS.Dynamo
		if dcfg == nil {
			return nil, fmt.Errorf("snapshot-store %q: persistence.aws.dynamo is required", cfg.ID)
		}
		if dcfg.TableName == "" {
			return nil, fmt.Errorf("snapshot-store %q: persistence.aws.dynamo.table-name is required", cfg.ID)
		}
		client, err := storage.NewDynamoClient(ctx, dcfg.Region, dcfg.EndpointOverride)
		if err != nil {
			return nil, fmt.Errorf("snapshot-store %q: persistence.aws.dynamo: %w", cfg.ID, err)
		}
		return snapdynamo.NewRepository(client, dcfg.TableName), nil
	case "scylla":
		scfg := cfg.Persistence.Scylla
		if scfg == nil {
			return nil, fmt.Errorf("snapshot-store %q: persistence.scylla is required", cfg.ID)
		}
		if len(scfg.Hosts) == 0 {
			return nil, fmt.Errorf("snapshot-store %q: persistence.scylla.hosts is required", cfg.ID)
		}
		if scfg.TableName == "" {
			return nil, fmt.Errorf("snapshot-store %q: persistence.scylla.table-name is required", cfg.ID)
		}
		session, err := storage.NewScyllaSession(scfg.Hosts, scfg.KeyspaceName)
		if err != nil {
			return nil, fmt.Errorf("snapshot-store %q: persistence.scylla: %w", cfg.ID, err)
		}
		if ds != nil {
			ds.Add(session.Close)
		}
		return snapscylla.NewRepository(session, scfg.TableName), nil
	case "in-memory":
		return snapinmemory.NewRepository(), nil
	default:
		return nil, fmt.Errorf("snapshot-store %q: persistence backend is required", cfg.ID)
	}
}

// persistenceMode resolves the snapshot persistence mode from config, defaulting
// to AllVersions (the SnapshotStore default).
func persistenceMode(cfg config.StoreRegistryConfig) (snapshotstore.SnapshotPersistenceMode, error) {
	switch cfg.Persistence.Mode {
	case "", "all-versions":
		return snapshotstore.AllVersions, nil
	case "latest-version":
		return snapshotstore.LatestVersion, nil
	default:
		return 0, fmt.Errorf("snapshot-store %q: persistence.mode %q not supported (use all-versions or latest-version)", cfg.ID, cfg.Persistence.Mode)
	}
}
