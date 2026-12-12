package redis

import (
	"context"
	"time"
)

// RedisCommand identifies a Redis command observed by middlewares.
type RedisCommand string

const (
	// CommandEval is the EVAL command (used by SET and DELETE).
	CommandEval RedisCommand = "EVAL"
	// CommandPing is the PING command.
	CommandPing RedisCommand = "PING"
)

// RedisFunc is the type-erased execution of a single Redis command, returning
// the command result boxed as any (bool for SET/DELETE, string for PING).
type RedisFunc func(ctx context.Context, address string, command RedisCommand) (any, error)

// RedisMiddleware wraps a Redis command execution. The first registered
// middleware is the outermost.
type RedisMiddleware func(next RedisFunc) RedisFunc

// RedisConnection is a single Redis node used by RedLock.
type RedisConnection interface {
	// Address returns the connection address (as configured).
	Address() string

	// Set acquires the lock hash field, returning true when acquired. ttl is the
	// lock validity.
	Set(ctx context.Context, hash RedisHash, ttl time.Duration) (bool, error)

	// Delete releases the lock hash field, returning true when it was released.
	Delete(ctx context.Context, hash RedisHash) (bool, error)

	// Ping checks the connection health, returning "PONG" on success.
	Ping(ctx context.Context) (string, error)

	// Close closes the connection.
	Close() error
}
