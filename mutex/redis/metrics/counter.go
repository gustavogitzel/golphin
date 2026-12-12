package metrics

import (
	"context"

	"github.com/gustavogitzel/golphin/metrics"
	"github.com/gustavogitzel/golphin/mutex/redis"
)

const (
	commandTotalCounter      = "golphin.mutex.redis.command.total.counter"
	commandSuccessfulCounter = "golphin.mutex.redis.command.successful.counter"
	commandFailedCounter     = "golphin.mutex.redis.command.failed.counter"
)

// CountingMiddleware returns a Redis middleware that counts commands (total,
// successful, failed).
func CountingMiddleware(meter metrics.Meter) redis.RedisMiddleware {
	return func(next redis.RedisFunc) redis.RedisFunc {
		return func(ctx context.Context, address string, command redis.RedisCommand) (any, error) {
			labels := redisLabels(address, command)

			result, err := next(ctx, address, command)

			meter.Counter(commandTotalCounter, "Total commands counter", labels).Inc()
			if err != nil {
				meter.Counter(commandFailedCounter, "Failed commands counter", redisErrorLabels(address, command, err)).Inc()
				return result, err
			}
			meter.Counter(commandSuccessfulCounter, "Successful commands counter", labels).Inc()
			return result, nil
		}
	}
}
