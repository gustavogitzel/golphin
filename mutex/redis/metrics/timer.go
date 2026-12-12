package metrics

import (
	"context"
	"time"

	"github.com/gustavogitzel/golphin/metrics"
	"github.com/gustavogitzel/golphin/mutex/redis"
)

const commandTotalTimer = "golphin.mutex.redis.command.total.timer"

// TimingMiddleware returns a Redis middleware that records the duration of each
// command.
func TimingMiddleware(meter metrics.Meter) redis.RedisMiddleware {
	return func(next redis.RedisFunc) redis.RedisFunc {
		return func(ctx context.Context, address string, command redis.RedisCommand) (any, error) {
			labels := redisLabels(address, command)
			start := time.Now()
			defer func() {
				meter.Timer(commandTotalTimer, "Total commands timer", labels).Record(time.Since(start))
			}()
			return next(ctx, address, command)
		}
	}
}
