// Package mutex provides distributed mutual exclusion via a Lock abstraction.
package mutex

import (
	"context"
	"errors"
	"time"
)

// Mutex acquires a lock around an execution, releasing it in a finally-like
// manner (release always runs and its failures are swallowed).
// Because Go interfaces cannot declare generic methods, WithLock is a
// package-level generic function instead of a method on an interface.
type Mutex struct {
	lock        Lock
	middlewares []MutexMiddleware
}

// MutexConfig configures a Mutex.
type MutexConfig struct {
	Lock        Lock
	Middlewares []MutexMiddleware
}

// NewMutex builds a validated Mutex. Lock is required.
func NewMutex(cfg MutexConfig) (*Mutex, error) {
	if cfg.Lock == nil {
		return nil, errors.New("lock must be configured")
	}
	return &Mutex{lock: cfg.Lock, middlewares: cfg.Middlewares}, nil
}

// WithLock acquires the lock for resourceKey (with the given ttl), runs
// execution, and releases the lock afterwards. Release failures are swallowed
// and any release error is ignored.
func WithLock[T any](ctx context.Context, m *Mutex, resourceKey ResourceKey, ttl time.Duration, execution func(context.Context) (T, error)) (T, error) {
	var zero T

	lockResult, err := m.acquire(ctx, resourceKey, ttl)
	if err != nil {
		return zero, err
	}

	result, execErr := execution(ctx)
	m.release(context.WithoutCancel(ctx), resourceKey, lockResult)
	return result, execErr
}

func (m *Mutex) acquire(ctx context.Context, resourceKey ResourceKey, ttl time.Duration) (LockResult, error) {
	execution := LockFunc(func(ctx context.Context, resourceKey ResourceKey) (LockResult, error) {
		return m.lock.Lock(ctx, resourceKey, ttl)
	})
	for i := len(m.middlewares) - 1; i >= 0; i-- {
		if m.middlewares[i].OnLock != nil {
			execution = m.middlewares[i].OnLock(execution)
		}
	}
	return execution(ctx, resourceKey)
}

func (m *Mutex) release(ctx context.Context, resourceKey ResourceKey, lockResult LockResult) {
	execution := ReleaseFunc(func(ctx context.Context, resourceKey ResourceKey, lockResult LockResult) error {
		return m.lock.Release(ctx, resourceKey, lockResult)
	})
	for i := len(m.middlewares) - 1; i >= 0; i-- {
		if m.middlewares[i].OnRelease != nil {
			execution = m.middlewares[i].OnRelease(execution)
		}
	}
	// Release failures are swallowed.
	_ = execution(ctx, resourceKey, lockResult)
}
