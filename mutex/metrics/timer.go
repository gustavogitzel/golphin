package metrics

import (
	"context"
	"time"

	"github.com/gustavogitzel/golphin/metrics"
	"github.com/gustavogitzel/golphin/mutex"
)

const (
	lockTotalTimer    = "golphin.mutex.lock.total.timer"
	releaseTotalTimer = "golphin.mutex.release.total.timer"
)

// TimingMiddleware returns a mutex decorator that records the duration of lock
// and release operations.
func TimingMiddleware(meter metrics.Meter) mutex.MutexMiddleware {
	return mutex.MutexMiddleware{
		OnLock:    timeLock(meter),
		OnRelease: timeRelease(meter),
	}
}

func timeLock(meter metrics.Meter) mutex.LockMiddleware {
	return func(next mutex.LockFunc) mutex.LockFunc {
		return func(ctx context.Context, resourceKey mutex.ResourceKey) (mutex.LockResult, error) {
			labels := mutexLabels(resourceKey)
			start := time.Now()
			defer func() {
				meter.Timer(lockTotalTimer, "Elapsed time of all lock calls", labels).Record(time.Since(start))
			}()
			return next(ctx, resourceKey)
		}
	}
}

func timeRelease(meter metrics.Meter) mutex.ReleaseMiddleware {
	return func(next mutex.ReleaseFunc) mutex.ReleaseFunc {
		return func(ctx context.Context, resourceKey mutex.ResourceKey, lockResult mutex.LockResult) error {
			labels := mutexLabels(resourceKey)
			start := time.Now()
			defer func() {
				meter.Timer(releaseTotalTimer, "Elapsed time of all release calls", labels).Record(time.Since(start))
			}()
			return next(ctx, resourceKey, lockResult)
		}
	}
}
