package redis

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestNewRedisConnectionValidation(t *testing.T) {
	if _, err := NewRedisConnection(RedisConnectionConfig{}); err == nil {
		t.Fatal("expected error for empty address")
	}
}

func TestRedisConnectionAppliesMiddlewares(t *testing.T) {
	var capturedAddr string
	var capturedCmd RedisCommand

	mw := RedisMiddleware(func(next RedisFunc) RedisFunc {
		return func(ctx context.Context, address string, command RedisCommand) (any, error) {
			capturedAddr = address
			capturedCmd = command
			return int64(1), nil // intercept, never call next (no real Redis)
		}
	})

	conn, err := NewRedisConnection(RedisConnectionConfig{Address: "localhost:6379", Middlewares: []RedisMiddleware{mw}})
	if err != nil {
		t.Fatalf("NewRedisConnection: %v", err)
	}

	ok, err := conn.Set(context.Background(), RedisHash{Key: "k", Field: "f"}, time.Minute)
	if err != nil {
		t.Fatalf("Set: %v", err)
	}
	if !ok {
		t.Fatal("Set = false, want true")
	}
	if capturedAddr != "localhost:6379" {
		t.Fatalf("address = %q, want localhost:6379", capturedAddr)
	}
	if capturedCmd != CommandEval {
		t.Fatalf("command = %q, want EVAL", capturedCmd)
	}
}

func TestRedisConnectionPingCommand(t *testing.T) {
	var capturedCmd RedisCommand

	mw := RedisMiddleware(func(next RedisFunc) RedisFunc {
		return func(ctx context.Context, address string, command RedisCommand) (any, error) {
			capturedCmd = command
			return "PONG", nil
		}
	})

	conn, err := NewRedisConnection(RedisConnectionConfig{Address: "localhost:6379", Middlewares: []RedisMiddleware{mw}})
	if err != nil {
		t.Fatalf("NewRedisConnection: %v", err)
	}

	pong, err := conn.Ping(context.Background())
	if err != nil {
		t.Fatalf("Ping: %v", err)
	}
	if pong != "PONG" {
		t.Fatalf("Ping = %q, want PONG", pong)
	}
	if capturedCmd != CommandPing {
		t.Fatalf("command = %q, want PING", capturedCmd)
	}
}

func TestRedisConnectionAddressDeleteClose(t *testing.T) {
	mw := RedisMiddleware(func(next RedisFunc) RedisFunc {
		return func(ctx context.Context, address string, command RedisCommand) (any, error) {
			return int64(1), nil
		}
	})

	conn, err := NewRedisConnection(RedisConnectionConfig{Address: "localhost:6379", Middlewares: []RedisMiddleware{mw}})
	if err != nil {
		t.Fatalf("NewRedisConnection: %v", err)
	}
	if conn.Address() != "localhost:6379" {
		t.Fatalf("Address() = %q", conn.Address())
	}

	ok, err := conn.Delete(context.Background(), RedisHash{Key: "k", Field: "f"})
	if err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if !ok {
		t.Fatal("Delete = false, want true")
	}

	if err := conn.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestRedisConnectionSetError(t *testing.T) {
	mw := RedisMiddleware(func(next RedisFunc) RedisFunc {
		return func(ctx context.Context, address string, command RedisCommand) (any, error) {
			return nil, errors.New("boom")
		}
	})

	conn, err := NewRedisConnection(RedisConnectionConfig{Address: "localhost:6379", Middlewares: []RedisMiddleware{mw}})
	if err != nil {
		t.Fatalf("NewRedisConnection: %v", err)
	}

	ok, err := conn.Set(context.Background(), RedisHash{Key: "k", Field: "f"}, time.Minute)
	if err == nil {
		t.Fatal("expected error")
	}
	if ok {
		t.Fatal("Set = true, want false on error")
	}
}

func TestRedisConnectionSkipsNilMiddleware(t *testing.T) {
	var capturedCmd RedisCommand
	intercept := RedisMiddleware(func(next RedisFunc) RedisFunc {
		return func(ctx context.Context, address string, command RedisCommand) (any, error) {
			capturedCmd = command
			return int64(1), nil
		}
	})
	empty := RedisMiddleware(nil)

	conn, err := NewRedisConnection(RedisConnectionConfig{Address: "localhost:6379", Middlewares: []RedisMiddleware{intercept, empty}})
	if err != nil {
		t.Fatalf("NewRedisConnection: %v", err)
	}

	ok, err := conn.Set(context.Background(), RedisHash{Key: "k", Field: "f"}, time.Minute)
	if err != nil {
		t.Fatalf("Set: %v", err)
	}
	if !ok {
		t.Fatal("Set = false, want true")
	}
	if capturedCmd != CommandEval {
		t.Fatalf("command = %q, want EVAL", capturedCmd)
	}
}
