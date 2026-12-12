package mutex

import "context"

// Pinger is implemented by locks that can report their backend health (e.g. the
// RedLock, which pings its Redis nodes). It is optional — locks without a ping
// capability simply report healthy.
type Pinger interface {
	Ping(ctx context.Context) error
}

// Ping checks the lock backend health. A lock that does not implement Pinger
// reports healthy (nil), so the health check degrades gracefully for non-Redis
// locks.
func (m *Mutex) Ping(ctx context.Context) error {
	if p, ok := m.lock.(Pinger); ok {
		return p.Ping(ctx)
	}
	return nil
}
