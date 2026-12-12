package relay

import "context"

// Stats reports outbox statistics for observability gauges.
type Stats struct {
	// Size is the number of pending entries in the outbox (the backlog).
	Size int64
	// Lag is the highest outbox id (0 when empty) — the watermark the relay
	// has to reach. With a DELETE-based outbox the last-deleted id is not
	// tracked, so this is the monotonic high-water mark rather than a strict
	// time lag.
	Lag int64
}

// StatsProvider is implemented by stores that can report outbox stats. It is
// optional: stores that don't implement it simply don't get the size/lag gauges.
type StatsProvider interface {
	Stats(ctx context.Context) (Stats, error)
}
