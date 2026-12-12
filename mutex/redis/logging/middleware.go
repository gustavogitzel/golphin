// Package logging provides a Redis middleware that logs command failures
// through the framework's logging.Logger facade.
package logging

import (
	"context"

	"github.com/gustavogitzel/golphin/logging"
	"github.com/gustavogitzel/golphin/mutex/redis"
)

// LoggingMiddleware returns a Redis middleware that logs command failures at
// error level.
func LoggingMiddleware(l logging.Logger) redis.RedisMiddleware {
	return func(next redis.RedisFunc) redis.RedisFunc {
		return func(ctx context.Context, address string, command redis.RedisCommand) (any, error) {
			result, err := next(ctx, address, command)
			if err != nil {
				l.ErrorContext(ctx, "error executing redis command",
					"command", string(command),
					"address", address,
					"message", err.Error(),
				)
				return result, err
			}
			return result, nil
		}
	}
}
