package redis

import (
	"errors"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/gustavogitzel/golphin/datadog"
)

// RedisConnectionConfig configures a connection.
type RedisConnectionConfig struct {
	// Address is the Redis server address ("host:port").
	Address string
	// SocketTimeout is the connection dial/read timeout.
	SocketTimeout time.Duration
	// CommandTimeout is the per-command timeout.
	CommandTimeout time.Duration
	// Middlewares observe each Redis command.
	Middlewares []RedisMiddleware
}

// NewRedisConnection builds a validated RedisConnection backed by go-redis.
// Address is required.
func NewRedisConnection(cfg RedisConnectionConfig) (RedisConnection, error) {
	if cfg.Address == "" {
		return nil, errors.New("address must be configured")
	}
	client := goredis.NewClient(&goredis.Options{
		Addr:         cfg.Address,
		DialTimeout:  cfg.SocketTimeout,
		ReadTimeout:  cfg.CommandTimeout,
		WriteTimeout: cfg.CommandTimeout,
	})
	datadog.WrapRedisClient(client)
	return &connection{
		address:     cfg.Address,
		client:      client,
		middlewares: cfg.Middlewares,
	}, nil
}
