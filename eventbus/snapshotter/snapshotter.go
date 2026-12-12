// Package snapshotter bridges the event bus with the snapshotter: domain events
// (single or stream version) trigger a snapshot of their aggregate once enough
// versions have accumulated.
package snapshotter

import (
	"context"

	"github.com/gustavogitzel/golphin"
)

// Snapshotter is the minimal surface this module consumes from the snapshotter
// package. The concrete *snapshotter.Snapshotter satisfies it directly.
type Snapshotter interface {
	TakeSnapshotIfNeeded(ctx context.Context, aggregateID golphin.AggregateID) error
}
