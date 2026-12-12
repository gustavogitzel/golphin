package redis

import (
	"context"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

// Lua scripts used to atomically acquire and release the lock hash field.
const (
	// setScript creates the hash field with value 1 and sets the key TTL only
	// when the key does not exist, returning 1 on success and 0 otherwise.
	setScript = "if (redis.call('exists', KEYS[1]) == 0) then redis.call('hincrby', KEYS[1], ARGV[1], 1); redis.call('pexpire', KEYS[1], ARGV[2]); return 1 else return 0 end;"

	// deleteScript removes the hash field only when it exists, returning 1 on
	// success and 0 otherwise.
	deleteScript = "if (redis.call('hexists', KEYS[1], ARGV[1]) == 1) then redis.call('hdel', KEYS[1], ARGV[1]); return 1 else return 0 end;"
)

// connection is a RedisConnection backed by a go-redis client.
type connection struct {
	address     string
	client      *goredis.Client
	middlewares []RedisMiddleware
}

// Address returns the connection address.
func (c *connection) Address() string { return c.address }

// Set implements RedisConnection.
func (c *connection) Set(ctx context.Context, hash RedisHash, ttl time.Duration) (bool, error) {
	result, err := c.execute(ctx, CommandEval, func(ctx context.Context) (any, error) {
		return c.client.Eval(ctx, setScript, []string{hash.Key}, hash.Field, ttl.Milliseconds()).Result()
	})
	if err != nil {
		return false, err
	}
	return result == int64(1), nil
}

// Delete implements RedisConnection.
func (c *connection) Delete(ctx context.Context, hash RedisHash) (bool, error) {
	result, err := c.execute(ctx, CommandEval, func(ctx context.Context) (any, error) {
		return c.client.Eval(ctx, deleteScript, []string{hash.Key}, hash.Field).Result()
	})
	if err != nil {
		return false, err
	}
	return result == int64(1), nil
}

// Ping implements RedisConnection.
func (c *connection) Ping(ctx context.Context) (string, error) {
	result, err := c.execute(ctx, CommandPing, func(ctx context.Context) (any, error) {
		return c.client.Ping(ctx).Result()
	})
	if err != nil {
		return "", err
	}
	s, _ := result.(string)
	return s, nil
}

// Close implements RedisConnection.
func (c *connection) Close() error {
	return c.client.Close()
}

func (c *connection) execute(ctx context.Context, command RedisCommand, execution func(context.Context) (any, error)) (any, error) {
	f := RedisFunc(func(ctx context.Context, address string, command RedisCommand) (any, error) {
		return execution(ctx)
	})
	for i := len(c.middlewares) - 1; i >= 0; i-- {
		if c.middlewares[i] != nil {
			f = c.middlewares[i](f)
		}
	}
	return f(ctx, c.address, command)
}
