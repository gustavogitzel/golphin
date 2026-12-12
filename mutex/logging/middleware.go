// Package logging provides a mutex decorator that logs lock and release
// operations through the framework's logging.Logger facade.
package logging

import (
	"context"
	"errors"
	"time"

	"github.com/gustavogitzel/golphin/logging"
	"github.com/gustavogitzel/golphin/mutex"
)

// LoggingMiddleware returns a mutex decorator that logs the lock and release
// operations at debug level (recording durations). A lock failure that is a
// LockError is logged at info level; any other failure is logged at error
// level. Release failures are logged at error level.
func LoggingMiddleware(l logging.Logger) mutex.MutexMiddleware {
	return mutex.MutexMiddleware{
		OnLock:    logLock(l),
		OnRelease: logRelease(l),
	}
}

func logLock(l logging.Logger) mutex.LockMiddleware {
	return func(next mutex.LockFunc) mutex.LockFunc {
		return func(ctx context.Context, resourceKey mutex.ResourceKey) (mutex.LockResult, error) {
			key := resourceKey.String()

			l.DebugContext(ctx, "starting lock", "resourceKey", key)
			start := time.Now()
			result, err := next(ctx, resourceKey)
			if err != nil {
				var le mutex.LockError
				if errors.As(err, &le) {
					l.InfoContext(ctx, "error locking resource", "resourceKey", key, "message", err.Error())
				} else {
					l.ErrorContext(ctx, "error locking resource", "resourceKey", key, "message", err.Error())
				}
				return result, err
			}

			l.DebugContext(ctx, "finished lock", "resourceKey", key, "duration", time.Since(start))
			return result, nil
		}
	}
}

func logRelease(l logging.Logger) mutex.ReleaseMiddleware {
	return func(next mutex.ReleaseFunc) mutex.ReleaseFunc {
		return func(ctx context.Context, resourceKey mutex.ResourceKey, lockResult mutex.LockResult) error {
			key := resourceKey.String()

			l.DebugContext(ctx, "starting release", "resourceKey", key)
			start := time.Now()
			err := next(ctx, resourceKey, lockResult)
			if err != nil {
				l.ErrorContext(ctx, "error releasing resource", "resourceKey", key, "message", err.Error())
				return err
			}

			l.DebugContext(ctx, "finished release", "resourceKey", key, "duration", time.Since(start))
			return nil
		}
	}
}
