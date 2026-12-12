package redis

import (
	"context"
	"fmt"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/gustavogitzel/golphin/mutex"
)

// RedLockResult holds the connections that acquired the lock.
type RedLockResult struct {
	LockConnections []RedisConnection
}

// RedLock is a Redis-backed mutex.Lock implementing the RedLock algorithm over a
// set of Redis connections, subject to a consistency level.
type RedLock struct {
	servicePrefix    string
	consistencyLevel ConsistencyLevel
	connections      []RedisConnection
}

// Ping implements mutex.Pinger: it pings every Redis connection, reporting the
// first failure.
func (r *RedLock) Ping(ctx context.Context) error {
	for _, conn := range r.connections {
		if _, err := conn.Ping(ctx); err != nil {
			return err
		}
	}
	return nil
}

// Lock implements mutex.Lock.
func (r *RedLock) Lock(ctx context.Context, resourceKey mutex.ResourceKey, ttl time.Duration) (mutex.LockResult, error) {
	hash := RedisHash{Key: r.resourceKeyString(resourceKey), Field: resourceKey.TransactionID.String()}
	start := time.Now()

	results := make([]redisResultStatus, len(r.connections))
	var g errgroup.Group
	for i := range r.connections {
		i := i
		g.Go(func() error {
			results[i] = r.lockOnConnection(ctx, start, ttl, hash, r.connections[i])
			return nil
		})
	}
	_ = g.Wait()

	available := make([]RedisConnection, 0, len(r.connections))
	for i, conn := range r.connections {
		if results[i] == resultOK {
			available = append(available, conn)
		}
	}

	if !r.consistencyLevel.IsAvailable(len(available), len(r.connections)) {
		// Rollback the acquired nodes; rollback failures are swallowed.
		_ = r.release(ctx, hash, available)
		return nil, r.handleError(hash, results)
	}

	return RedLockResult{LockConnections: available}, nil
}

// Release implements mutex.Lock.
func (r *RedLock) Release(ctx context.Context, resourceKey mutex.ResourceKey, lockResult mutex.LockResult) error {
	rl, ok := lockResult.(RedLockResult)
	if !ok {
		return fmt.Errorf("unexpected lock result type %T", lockResult)
	}
	hash := RedisHash{Key: r.resourceKeyString(resourceKey), Field: resourceKey.TransactionID.String()}
	return r.release(ctx, hash, rl.LockConnections)
}

func (r *RedLock) lockOnConnection(ctx context.Context, start time.Time, ttl time.Duration, hash RedisHash, conn RedisConnection) redisResultStatus {
	currentTTL := ttl - time.Since(start)
	if currentTTL <= 0 {
		return resultNonOK
	}
	ok, err := conn.Set(ctx, hash, currentTTL)
	if err != nil {
		return resultUnavailable
	}
	if ok {
		return resultOK
	}
	return resultNonOK
}

func (r *RedLock) handleError(hash RedisHash, results []redisResultStatus) error {
	available := countStatus(results, resultOK)
	nonOK := countStatus(results, resultNonOK)
	unavailable := countStatus(results, resultUnavailable)

	if nonOK > unavailable {
		cause := RedLockLockError{ConsistencyLevel: r.consistencyLevel.String(), AvailableNodes: available}
		return mutex.LockError{
			Message: fmt.Sprintf("It wasn't possible to lock the %s key with %s field. Detail: %s", hash.Key, hash.Field, cause.Error()),
			Cause:   cause,
		}
	}

	cause := RedLockUnavailableConnectionError{
		ConsistencyLevel: r.consistencyLevel.String(),
		AvailableNodes:   available,
		UnavailableNodes: unavailable,
	}
	return mutex.UnexpectedError{
		Message: fmt.Sprintf("It wasn't possible to lock the %s key with %s field. Detail: %s", hash.Key, hash.Field, cause.Error()),
		Cause:   cause,
	}
}

func (r *RedLock) release(ctx context.Context, hash RedisHash, connections []RedisConnection) error {
	released := make([]bool, len(connections))
	var g errgroup.Group
	for i := range connections {
		i := i
		g.Go(func() error {
			released[i] = r.tryRelease(ctx, hash, connections[i])
			return nil
		})
	}
	_ = g.Wait()

	releasedCount := 0
	for _, ok := range released {
		if ok {
			releasedCount++
		}
	}
	if releasedCount < len(connections) {
		cause := RedLockReleaseError{ReleasedNodes: releasedCount, TotalNodes: len(connections)}
		return mutex.ReleaseError{
			Message: fmt.Sprintf("It wasn't possible to release the %s key with %s field. Detail: %s", hash.Key, hash.Field, cause.Error()),
			Cause:   cause,
		}
	}
	return nil
}

func (r *RedLock) tryRelease(ctx context.Context, hash RedisHash, conn RedisConnection) bool {
	ok, err := conn.Delete(ctx, hash)
	if err != nil {
		return false
	}
	return ok
}

func (r *RedLock) resourceKeyString(resourceKey mutex.ResourceKey) string {
	return r.servicePrefix + ":" + string(resourceKey.Type) + ":" + string(resourceKey.ID)
}

type redisResultStatus int

const (
	resultOK redisResultStatus = iota
	resultNonOK
	resultUnavailable
)

func countStatus(results []redisResultStatus, status redisResultStatus) int {
	count := 0
	for _, r := range results {
		if r == status {
			count++
		}
	}
	return count
}
