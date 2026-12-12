package logging

import (
	"context"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/logging"
	"github.com/gustavogitzel/golphin/snapshotbus"
)

// LoggingSnapshotHandlerMiddleware logs the handling of a snapshot and its
// duration.
func LoggingSnapshotHandlerMiddleware[ID golphin.AggregateID, A golphin.AggregateRoot[ID]](l logging.Logger) snapshotbus.SnapshotHandlerMiddleware[ID, A] {
	return func(next snapshotbus.SnapshotHandleFunc[ID, A]) snapshotbus.SnapshotHandleFunc[ID, A] {
		return func(ctx context.Context, snapshot snapshotbus.HandledSnapshot[ID, A]) error {
			key := snapshot.Dispatched.AggregateKey.String()
			version := snapshot.Dispatched.Snapshot.Version.String()

			l.DebugContext(ctx, "handling snapshot", "aggregate", key, "version", version)

			start := time.Now()
			err := next(ctx, snapshot)
			duration := time.Since(start)

			if err != nil {
				l.ErrorContext(ctx, "snapshot handling failed", "aggregate", key, "version", version, "duration", duration, "error", err)
				return err
			}

			l.DebugContext(ctx, "snapshot handled", "aggregate", key, "version", version, "duration", duration)
			return nil
		}
	}
}
