// Package redis provides a RedLock implementation of mutex.Lock backed by Redis
// hash-based distributed locks.
package redis

// RedisHash identifies a specific lock within Redis: the hash key (the locked
// resource) and the hash field (the transaction id of the lock attempt).
type RedisHash struct {
	Key   string
	Field string
}
