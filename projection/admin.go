package projection

import (
	"context"
	"errors"
	"slices"
	"time"
)

// ErrSubscriptionNotFound is returned by Replay when the subscription name is
// not registered on the manager.
var ErrSubscriptionNotFound = errors.New("projection: subscription not found")

// Status is the per-subscription admin view: where the subscription's checkpoint
// is, how far it is from the head (lag), and when it last advanced.
type Status struct {
	Name         SubscriptionName `json:"name"`
	LastGlobalID int64            `json:"lastGlobalID"`
	Lag          int64            `json:"lag"`
	UpdatedAt    time.Time        `json:"updatedAt"`
}

// ManagerAdmin is the non-generic admin surface of a projection manager,
// consumed by the HTTP endpoints. It exists because the generic Manager[ID, E]
// cannot be referenced from non-generic code.
type ManagerAdmin interface {
	Replay(ctx context.Context, name SubscriptionName) error
	Status(ctx context.Context) ([]Status, error)
}

// Replay resets a subscription from zero: it runs the domain reset callback (if
// any) and zeroes the checkpoint, so the poll loop rebuilds the read model from
// the beginning. It is safe to call while the manager is running — the
// version-guard upsert makes re-application idempotent, so in-flight events are
// simply applied again in order.
func (m *Manager[ID, E]) Replay(ctx context.Context, name SubscriptionName) error {
	m.mu.Lock()
	sub, ok := m.subs[name]
	m.mu.Unlock()
	if !ok {
		return ErrSubscriptionNotFound
	}
	if sub.resetFn != nil {
		if err := sub.resetFn(ctx); err != nil {
			return err
		}
	}
	return m.checkpoints.Set(ctx, name, Checkpoint{LastGlobalID: 0})
}

// Status reports each registered subscription's checkpoint, lag and last update,
// in stable (name-sorted) order. Lag is only meaningful when the source
// implements HeadProvider; otherwise it is reported as 0.
func (m *Manager[ID, E]) Status(ctx context.Context) ([]Status, error) {
	m.mu.Lock()
	names := make([]SubscriptionName, 0, len(m.subs))
	for name := range m.subs {
		names = append(names, name)
	}
	m.mu.Unlock()
	slices.Sort(names)

	var head int64
	if m.head != nil {
		h, err := m.head.Head(ctx)
		if err != nil {
			return nil, err
		}
		head = h
	}

	out := make([]Status, 0, len(names))
	for _, name := range names {
		cp, err := m.checkpoints.Get(ctx, name)
		if err != nil {
			return nil, err
		}
		out = append(out, Status{
			Name:         name,
			LastGlobalID: cp.LastGlobalID,
			Lag:          head - cp.LastGlobalID,
			UpdatedAt:    cp.UpdatedAt,
		})
	}
	return out, nil
}
