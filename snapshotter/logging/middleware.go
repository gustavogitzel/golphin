// Package logging provides a snapshotter decorator that logs the check and
// take operations through the framework's logging.Logger facade.
package logging

import (
	"context"
	"reflect"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/logging"
	"github.com/gustavogitzel/golphin/snapshotter"
)

// AggregateRegistry is the minimal registry the logging middleware consumes to
// resolve an aggregate id back to its aggregate name.
type AggregateRegistry interface {
	FindByAggregateID(id golphin.AggregateID) (golphin.AggregateMetadata, error)
}

// LoggingMiddleware returns a snapshotter decorator that logs the check and take
// operations at debug level, recording durations. Failures propagate unchanged
// (they are logged by the caller).
func LoggingMiddleware(l logging.Logger, registry AggregateRegistry) snapshotter.SnapshotterMiddleware {
	return snapshotter.SnapshotterMiddleware{
		CheckSnapshot: logCheck(l, registry),
		TakeSnapshot:  logTake(l, registry),
	}
}

// aggregateKey renders the "type:id" key from the aggregate id, mirroring the
// the aggregate metadata key used by the logging decorator.
func aggregateKey(registry AggregateRegistry, id golphin.AggregateID) string {
	name := reflect.TypeOf(id).String()
	if m, err := registry.FindByAggregateID(id); err == nil {
		name = m.Name
	}
	return golphin.AggregateKey{AggregateType: name, AggregateID: id.String()}.String()
}

func logCheck(l logging.Logger, registry AggregateRegistry) snapshotter.CheckSnapshotMiddleware {
	return func(next snapshotter.CheckSnapshotFunc) snapshotter.CheckSnapshotFunc {
		return func(ctx context.Context, aggregateID golphin.AggregateID) (golphin.VersionRange, error) {
			k := aggregateKey(registry, aggregateID)

			l.DebugContext(ctx, "checking snapshot version range", "aggregateKey", k)

			start := time.Now()
			versionRange, err := next(ctx, aggregateID)
			if err != nil {
				return versionRange, err
			}

			l.DebugContext(ctx, "snapshot version range checked", "aggregateKey", k, "duration", time.Since(start))
			return versionRange, nil
		}
	}
}

func logTake(l logging.Logger, registry AggregateRegistry) snapshotter.TakeSnapshotMiddleware {
	return func(next snapshotter.TakeSnapshotFunc) snapshotter.TakeSnapshotFunc {
		return func(ctx context.Context, aggregateID golphin.AggregateID) error {
			k := aggregateKey(registry, aggregateID)

			l.DebugContext(ctx, "taking snapshot", "aggregateKey", k)

			start := time.Now()
			err := next(ctx, aggregateID)
			if err != nil {
				return err
			}

			l.DebugContext(ctx, "snapshot taken", "aggregateKey", k, "duration", time.Since(start))
			return nil
		}
	}
}
