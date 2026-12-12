package redis

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin/mutex"
)

func TestNewRedLockValidation(t *testing.T) {
	t.Run("missing service prefix", func(t *testing.T) {
		_, err := NewRedLock(RedLockConfig{ConsistencyLevel: All, Connections: []RedisConnection{&mockRedisConnection{}}})
		if err == nil {
			t.Fatal("expected error for missing servicePrefix")
		}
	})
	t.Run("missing consistency level", func(t *testing.T) {
		_, err := NewRedLock(RedLockConfig{ServicePrefix: "svc", Connections: []RedisConnection{&mockRedisConnection{}}})
		if err == nil {
			t.Fatal("expected error for missing consistencyLevel")
		}
	})
	t.Run("empty connections", func(t *testing.T) {
		_, err := NewRedLock(RedLockConfig{ServicePrefix: "svc", ConsistencyLevel: All})
		if err == nil {
			t.Fatal("expected error for empty connections")
		}
	})
	t.Run("all with zero connections", func(t *testing.T) {
		_, err := NewRedLock(RedLockConfig{ServicePrefix: "svc", ConsistencyLevel: All, Connections: []RedisConnection{}})
		if err == nil {
			t.Fatal("expected error for ALL with zero connections")
		}
	})
	t.Run("quorum with two connections", func(t *testing.T) {
		conns := []RedisConnection{&mockRedisConnection{}, &mockRedisConnection{}}
		_, err := NewRedLock(RedLockConfig{ServicePrefix: "svc", ConsistencyLevel: Quorum, Connections: conns})
		if err == nil {
			t.Fatal("expected error for QUORUM with 2 connections")
		}
	})
}

func TestRedLockLockSuccess(t *testing.T) {
	conns := []RedisConnection{
		&mockRedisConnection{setOk: true},
		&mockRedisConnection{setOk: true},
		&mockRedisConnection{setOk: true},
	}
	rl := &RedLock{servicePrefix: "svc", consistencyLevel: Quorum, connections: conns}

	result, err := rl.Lock(context.Background(), testResourceKey(), time.Minute)
	if err != nil {
		t.Fatalf("Lock: %v", err)
	}
	rr, ok := result.(RedLockResult)
	if !ok {
		t.Fatalf("result type = %T, want RedLockResult", result)
	}
	if len(rr.LockConnections) != 3 {
		t.Fatalf("lockConnections = %d, want 3", len(rr.LockConnections))
	}
}

func TestRedLockLockQuorumMinimum(t *testing.T) {
	// 5 nodes, quorum = 3, exactly 3 available -> lock succeeds.
	conns := []RedisConnection{
		&mockRedisConnection{setOk: true},
		&mockRedisConnection{setOk: true},
		&mockRedisConnection{setOk: true},
		&mockRedisConnection{setOk: false},
		&mockRedisConnection{setOk: false},
	}
	rl := &RedLock{servicePrefix: "svc", consistencyLevel: Quorum, connections: conns}

	result, err := rl.Lock(context.Background(), testResourceKey(), time.Minute)
	if err != nil {
		t.Fatalf("Lock: %v", err)
	}
	rr := result.(RedLockResult)
	if len(rr.LockConnections) != 3 {
		t.Fatalf("lockConnections = %d, want 3", len(rr.LockConnections))
	}
}

func TestRedLockLockKeyFormat(t *testing.T) {
	conn := &mockRedisConnection{setOk: true}
	rl := &RedLock{servicePrefix: "svc", consistencyLevel: All, connections: []RedisConnection{conn}}

	if _, err := rl.Lock(context.Background(), testResourceKey(), time.Minute); err != nil {
		t.Fatalf("Lock: %v", err)
	}
	if conn.setHash.Key != "svc:aggregateA:id-1" {
		t.Fatalf("hash key = %q, want svc:aggregateA:id-1", conn.setHash.Key)
	}
	if conn.setHash.Field != "tx-1" {
		t.Fatalf("hash field = %q, want tx-1", conn.setHash.Field)
	}
}

func TestRedLockLockFailsWithLockError(t *testing.T) {
	// nonOK(3) > unavailable(1) -> LockError, and the acquired node is rolled back.
	conns := []RedisConnection{
		&mockRedisConnection{setOk: true, delOk: true},
		&mockRedisConnection{setOk: false},
		&mockRedisConnection{setOk: false},
		&mockRedisConnection{setOk: false},
		&mockRedisConnection{setErr: errors.New("conn down")},
	}
	rl := &RedLock{servicePrefix: "svc", consistencyLevel: Quorum, connections: conns}

	_, err := rl.Lock(context.Background(), testResourceKey(), time.Minute)
	var le mutex.LockError
	if !errors.As(err, &le) {
		t.Fatalf("err = %v, want LockError", err)
	}
	if got := conns[0].(*mockRedisConnection).delCalls; got != 1 {
		t.Fatalf("rollback delete calls = %d, want 1", got)
	}
}

func TestRedLockLockFailsWithUnexpectedError(t *testing.T) {
	// unavailable(3) > nonOK(1) -> UnexpectedError.
	conns := []RedisConnection{
		&mockRedisConnection{setOk: true, delOk: true},
		&mockRedisConnection{setOk: false},
		&mockRedisConnection{setErr: errors.New("conn down")},
		&mockRedisConnection{setErr: errors.New("conn down")},
		&mockRedisConnection{setErr: errors.New("conn down")},
	}
	rl := &RedLock{servicePrefix: "svc", consistencyLevel: Quorum, connections: conns}

	_, err := rl.Lock(context.Background(), testResourceKey(), time.Minute)
	var ue mutex.UnexpectedError
	if !errors.As(err, &ue) {
		t.Fatalf("err = %v, want UnexpectedError", err)
	}
}

func TestRedLockReleaseSuccess(t *testing.T) {
	conns := []RedisConnection{&mockRedisConnection{delOk: true}, &mockRedisConnection{delOk: true}}
	rl := &RedLock{servicePrefix: "svc", consistencyLevel: All, connections: conns}

	if err := rl.Release(context.Background(), testResourceKey(), RedLockResult{LockConnections: conns}); err != nil {
		t.Fatalf("Release: %v", err)
	}
}

func TestRedLockReleasePartialFailure(t *testing.T) {
	conns := []RedisConnection{
		&mockRedisConnection{delOk: true},
		&mockRedisConnection{delOk: false},
		&mockRedisConnection{delErr: errors.New("conn down")},
	}
	rl := &RedLock{servicePrefix: "svc", consistencyLevel: Quorum, connections: conns}

	err := rl.Release(context.Background(), testResourceKey(), RedLockResult{LockConnections: conns})
	var re mutex.ReleaseError
	if !errors.As(err, &re) {
		t.Fatalf("err = %v, want ReleaseError", err)
	}
}

func TestRedLockReleaseWrongResultType(t *testing.T) {
	rl := &RedLock{servicePrefix: "svc", consistencyLevel: All, connections: []RedisConnection{&mockRedisConnection{}}}

	if err := rl.Release(context.Background(), testResourceKey(), "not-a-redlock-result"); err == nil {
		t.Fatal("expected error for wrong lock result type")
	}
}

func TestRedLockErrorMessages(t *testing.T) {
	if got := (RedLockLockError{ConsistencyLevel: "QUORUM", AvailableNodes: 1}).Error(); got != "The available nodes (1) to lock is less than consistency level (QUORUM) allowed." {
		t.Fatalf("RedLockLockError.Error() = %q", got)
	}
	if got := (RedLockReleaseError{ReleasedNodes: 2, TotalNodes: 5}).Error(); got != "The number of nodes that released the key (2) is less than the total number of nodes (5)." {
		t.Fatalf("RedLockReleaseError.Error() = %q", got)
	}
	if got := (RedLockUnavailableConnectionError{ConsistencyLevel: "QUORUM", AvailableNodes: 1, UnavailableNodes: 3}).Error(); got != "The available nodes (1) to lock is less than consistency level (QUORUM) allowed and the number of nodes presents problems to connect on redis is (3)." {
		t.Fatalf("RedLockUnavailableConnectionError.Error() = %q", got)
	}
}

func TestRedLockLockExpiredTTL(t *testing.T) {
	conn := &mockRedisConnection{setOk: true}
	rl := &RedLock{servicePrefix: "svc", consistencyLevel: All, connections: []RedisConnection{conn}}

	_, err := rl.Lock(context.Background(), testResourceKey(), 0)
	var le mutex.LockError
	if !errors.As(err, &le) {
		t.Fatalf("err = %v, want LockError", err)
	}
	if conn.setCalls != 0 {
		t.Fatalf("set calls = %d, want 0 (expired ttl)", conn.setCalls)
	}
}

func TestValidateConsistencyLevelAllEmpty(t *testing.T) {
	if err := validateConsistencyLevel(All, []RedisConnection{}); err == nil {
		t.Fatal("expected error for ALL with zero connections")
	}
}

func TestNewRedLockSuccess(t *testing.T) {
	lock, err := NewRedLock(RedLockConfig{ServicePrefix: "svc", ConsistencyLevel: All, Connections: []RedisConnection{&mockRedisConnection{}}})
	if err != nil {
		t.Fatalf("NewRedLock: %v", err)
	}
	if lock == nil {
		t.Fatal("lock must not be nil")
	}
}

func TestValidateConsistencyLevelSuccess(t *testing.T) {
	if err := validateConsistencyLevel(All, []RedisConnection{&mockRedisConnection{}}); err != nil {
		t.Fatalf("All: %v", err)
	}
	if err := validateConsistencyLevel(Quorum, []RedisConnection{&mockRedisConnection{}, &mockRedisConnection{}, &mockRedisConnection{}}); err != nil {
		t.Fatalf("Quorum: %v", err)
	}
}
