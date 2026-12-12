package projection

import (
	"context"
	"time"
)

// SubscriptionName identifies one projection subscription. Each subscription has
// its own checkpoint, so N projections with different paces (catch-up, live,
// replay) progress independently.
type SubscriptionName string

// Checkpoint is the cursor of a subscription over the global ordered event
// store: the last global id it has applied. It is intentionally opaque — the
// manager, not the user, owns advancing it.
type Checkpoint struct {
	// LastGlobalID is the last processed global id (0 means "from the
	// beginning"). The id is backend-specific; on Postgres it is the
	// order_event_stream.id BIGSERIAL.
	LastGlobalID int64
	// UpdatedAt is when this checkpoint was last committed, used for the
	// checkpoint-age gauge.
	UpdatedAt time.Time
}

// CheckpointStore persists and loads checkpoints by subscription name. It is
// backend-agnostic (inmemory, postgres, ...).
//
// Get returns the zero-value Checkpoint (LastGlobalID == 0) when the
// subscription has no checkpoint yet — not an error. That sentinel is what lets
// a fresh subscription catch up from the beginning.
type CheckpointStore interface {
	Get(ctx context.Context, name SubscriptionName) (Checkpoint, error)
	Set(ctx context.Context, name SubscriptionName, cp Checkpoint) error
}
