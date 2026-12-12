// Package logging provides snapshot bus middleware that logs snapshot dispatch
// and handling through the framework's logging.Logger facade.
package logging

import (
	"context"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/logging"
	"github.com/gustavogitzel/golphin/snapshotbus"
)

// LoggingSnapshotDispatcherMiddleware logs the dispatch of a snapshot and its
// duration.
func LoggingSnapshotDispatcherMiddleware[ID golphin.AggregateID, A golphin.AggregateRoot[ID]](l logging.Logger) snapshotbus.SnapshotDispatcherMiddleware[ID, A] {
	return func(next snapshotbus.SnapshotDispatchFunc[ID, A]) snapshotbus.SnapshotDispatchFunc[ID, A] {
		return func(ctx context.Context, snapshot snapshotbus.DispatchedSnapshot[ID, A]) error {
			key := snapshot.AggregateKey.String()
			version := snapshot.Snapshot.Version.String()

			l.DebugContext(ctx, "dispatching snapshot", "aggregate", key, "version", version)

			start := time.Now()
			err := next(ctx, snapshot)
			duration := time.Since(start)

			if err != nil {
				l.ErrorContext(ctx, "snapshot dispatch failed", "aggregate", key, "version", version, "duration", duration, "error", err)
				return err
			}

			l.DebugContext(ctx, "snapshot dispatched", "aggregate", key, "version", version, "duration", duration)
			return nil
		}
	}
}
