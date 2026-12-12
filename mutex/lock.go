package mutex

import (
	"context"
	"time"
)

// LockResult is the opaque result of a successful Lock. Its concrete type is
// defined by the Lock implementation (e.g. RedLockResult).
type LockResult interface{}

// Lock acquires and releases a distributed lock.
type Lock interface {
	// Lock acquires the lock for resourceKey, valid for ttl. It returns an
	// opaque LockResult to be passed back to Release.
	Lock(ctx context.Context, resourceKey ResourceKey, ttl time.Duration) (LockResult, error)

	// Release releases the lock acquired for resourceKey using lockResult.
	Release(ctx context.Context, resourceKey ResourceKey, lockResult LockResult) error
}
