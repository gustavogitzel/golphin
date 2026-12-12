package mutex

import "context"

// LockFunc executes a lock.
type LockFunc func(ctx context.Context, resourceKey ResourceKey) (LockResult, error)

// LockMiddleware wraps a lock execution (middleware). The first registered
// middleware is the outermost.
type LockMiddleware func(next LockFunc) LockFunc

// ReleaseFunc executes a release.
type ReleaseFunc func(ctx context.Context, resourceKey ResourceKey, lockResult LockResult) error

// ReleaseMiddleware wraps a release execution (middleware). The first
// registered middleware is the outermost.
type ReleaseMiddleware func(next ReleaseFunc) ReleaseFunc

// MutexMiddleware observes lock and release operations. Every field is optional
// (nil means no-op). Middlewares are type-erased: they observe the resource key;
// the concrete lock result type is not visible to them.
type MutexMiddleware struct {
	OnLock    LockMiddleware
	OnRelease ReleaseMiddleware
}
