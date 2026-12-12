package metrics

import (
	"context"

	"github.com/gustavogitzel/golphin/metrics"
	"github.com/gustavogitzel/golphin/mutex"
)

const (
	lockTotalCounter      = "golphin.mutex.lock.total.counter"
	lockSuccessfulCounter = "golphin.mutex.lock.successful.counter"
	lockFailedCounter     = "golphin.mutex.lock.failed.counter"
	releaseTotalCounter   = "golphin.mutex.release.total.counter"
	releaseSuccessfulCntr = "golphin.mutex.release.successful.counter"
	releaseFailedCounter  = "golphin.mutex.release.failed.counter"
)

// CountingMiddleware returns a mutex decorator that counts lock and release
// operations (total, successful, failed).
func CountingMiddleware(meter metrics.Meter) mutex.MutexMiddleware {
	return mutex.MutexMiddleware{
		OnLock:    countLock(meter),
		OnRelease: countRelease(meter),
	}
}

func countLock(meter metrics.Meter) mutex.LockMiddleware {
	return func(next mutex.LockFunc) mutex.LockFunc {
		return func(ctx context.Context, resourceKey mutex.ResourceKey) (mutex.LockResult, error) {
			labels := mutexLabels(resourceKey)

			result, err := next(ctx, resourceKey)

			meter.Counter(lockTotalCounter, "Total lock counter", labels).Inc()
			if err != nil {
				meter.Counter(lockFailedCounter, "Failed lock counter", mutexErrorLabels(resourceKey, err)).Inc()
				return result, err
			}
			meter.Counter(lockSuccessfulCounter, "Successful lock counter", labels).Inc()
			return result, nil
		}
	}
}

func countRelease(meter metrics.Meter) mutex.ReleaseMiddleware {
	return func(next mutex.ReleaseFunc) mutex.ReleaseFunc {
		return func(ctx context.Context, resourceKey mutex.ResourceKey, lockResult mutex.LockResult) error {
			labels := mutexLabels(resourceKey)

			err := next(ctx, resourceKey, lockResult)

			meter.Counter(releaseTotalCounter, "Total release counter", labels).Inc()
			if err != nil {
				meter.Counter(releaseFailedCounter, "Failed release counter", mutexErrorLabels(resourceKey, err)).Inc()
				return err
			}
			meter.Counter(releaseSuccessfulCntr, "Successful release counter", labels).Inc()
			return nil
		}
	}
}
