// Package logging provides a snapshot store decorator that logs save, find,
// remove and find-latest-version operations through the framework's
// logging.Logger facade.
package logging

import (
	"context"
	"reflect"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/logging"
	"github.com/gustavogitzel/golphin/snapshotstore"
)

// AggregateRegistry is the minimal registry the logging middleware consumes to
// resolve an aggregate id back to its aggregate name.
type AggregateRegistry interface {
	FindByAggregateID(id golphin.AggregateID) (golphin.AggregateMetadata, error)
}

// LoggingMiddleware returns a snapshot store decorator that logs every operation
// at debug level, failures at error level, and records durations.
// Because the decorator is type-erased, the four find variants (snapshot,
// latest, latest-after-version, latest-up-to-version) all observe through the
// same find middleware and therefore cannot qualify the version in the message.
func LoggingMiddleware(l logging.Logger, registry AggregateRegistry) snapshotstore.SnapshotStoreMiddleware {
	return snapshotstore.SnapshotStoreMiddleware{
		SaveSnapshot:      logSave(l, registry),
		FindSnapshot:      logFind(l, registry),
		RemoveSnapshot:    logRemove(l, registry),
		FindLatestVersion: logFindLatest(l, registry),
	}
}

func aggregateKey(registry AggregateRegistry, id golphin.AggregateID) string {
	name := reflect.TypeOf(id).String()
	if m, err := registry.FindByAggregateID(id); err == nil {
		name = m.Name
	}
	return golphin.AggregateKey{AggregateType: name, AggregateID: id.String()}.String()
}

func logSave(l logging.Logger, registry AggregateRegistry) snapshotstore.SaveMiddleware {
	return func(next snapshotstore.SaveFunc) snapshotstore.SaveFunc {
		return func(ctx context.Context, id snapshotstore.SnapshotStoreID, aggregateID golphin.AggregateID, raw snapshotstore.RawAggregateSnapshot) error {
			k := aggregateKey(registry, aggregateID)

			l.DebugContext(ctx, "saving snapshot",
				"snapshotStoreId", id.String(),
				"aggregateKey", k,
				"version", raw.Version.String(),
			)

			start := time.Now()
			err := next(ctx, id, aggregateID, raw)
			if err != nil {
				l.ErrorContext(ctx, "failed to save snapshot",
					"snapshotStoreId", id.String(),
					"aggregateKey", k,
					"version", raw.Version.String(),
					"error", err,
				)
				return err
			}

			l.DebugContext(ctx, "snapshot saved",
				"snapshotStoreId", id.String(),
				"aggregateKey", k,
				"version", raw.Version.String(),
				"duration", time.Since(start),
			)
			return nil
		}
	}
}

func logFind(l logging.Logger, registry AggregateRegistry) snapshotstore.FindMiddleware {
	return func(next snapshotstore.FindFunc) snapshotstore.FindFunc {
		return func(ctx context.Context, id snapshotstore.SnapshotStoreID, aggregateID golphin.AggregateID) (*snapshotstore.RawAggregateSnapshot, error) {
			k := aggregateKey(registry, aggregateID)

			l.DebugContext(ctx, "finding snapshot",
				"snapshotStoreId", id.String(),
				"aggregateKey", k,
			)

			start := time.Now()
			raw, err := next(ctx, id, aggregateID)
			if err != nil {
				l.ErrorContext(ctx, "failed to find snapshot",
					"snapshotStoreId", id.String(),
					"aggregateKey", k,
					"error", err,
				)
				return raw, err
			}

			if raw == nil {
				l.DebugContext(ctx, "snapshot not found",
					"snapshotStoreId", id.String(),
					"aggregateKey", k,
					"duration", time.Since(start),
				)
				return nil, nil
			}

			l.DebugContext(ctx, "snapshot found",
				"snapshotStoreId", id.String(),
				"aggregateKey", k,
				"version", raw.Version.String(),
				"duration", time.Since(start),
			)
			return raw, nil
		}
	}
}

func logRemove(l logging.Logger, registry AggregateRegistry) snapshotstore.RemoveMiddleware {
	return func(next snapshotstore.RemoveFunc) snapshotstore.RemoveFunc {
		return func(ctx context.Context, id snapshotstore.SnapshotStoreID, aggregateID golphin.AggregateID, version *golphin.Version) error {
			k := aggregateKey(registry, aggregateID)

			args := []any{"snapshotStoreId", id.String(), "aggregateKey", k}
			if version != nil {
				args = append(args, "version", version.String())
			}
			l.DebugContext(ctx, "removing snapshot", args...)

			start := time.Now()
			err := next(ctx, id, aggregateID, version)
			if err != nil {
				errArgs := append(append([]any{}, args...), "error", err)
				l.ErrorContext(ctx, "failed to remove snapshot", errArgs...)
				return err
			}

			l.DebugContext(ctx, "snapshot removed", append(append([]any{}, args...), "duration", time.Since(start))...)
			return nil
		}
	}
}

func logFindLatest(l logging.Logger, registry AggregateRegistry) snapshotstore.FindLatestMiddleware {
	return func(next snapshotstore.FindLatestFunc) snapshotstore.FindLatestFunc {
		return func(ctx context.Context, id snapshotstore.SnapshotStoreID, aggregateID golphin.AggregateID) (golphin.Version, error) {
			k := aggregateKey(registry, aggregateID)

			l.DebugContext(ctx, "finding latest snapshot version",
				"snapshotStoreId", id.String(),
				"aggregateKey", k,
			)

			start := time.Now()
			version, err := next(ctx, id, aggregateID)
			if err != nil {
				l.ErrorContext(ctx, "failed to find latest snapshot version",
					"snapshotStoreId", id.String(),
					"aggregateKey", k,
					"error", err,
				)
				return version, err
			}

			l.DebugContext(ctx, "latest snapshot version found",
				"snapshotStoreId", id.String(),
				"aggregateKey", k,
				"version", version.String(),
				"duration", time.Since(start),
			)
			return version, nil
		}
	}
}
