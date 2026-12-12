package redis

import (
	"context"
	"time"

	"github.com/gustavogitzel/golphin/mutex"
)

type mockRedisConnection struct {
	address  string
	setOk    bool
	setErr   error
	delOk    bool
	delErr   error
	setCalls int
	delCalls int
	setHash  RedisHash
	delHash  RedisHash
}

func (m *mockRedisConnection) Address() string { return m.address }

func (m *mockRedisConnection) Set(_ context.Context, hash RedisHash, _ time.Duration) (bool, error) {
	m.setCalls++
	m.setHash = hash
	return m.setOk, m.setErr
}

func (m *mockRedisConnection) Delete(_ context.Context, hash RedisHash) (bool, error) {
	m.delCalls++
	m.delHash = hash
	return m.delOk, m.delErr
}

func (m *mockRedisConnection) Ping(context.Context) (string, error) { return "PONG", nil }
func (m *mockRedisConnection) Close() error                         { return nil }

func testResourceKey() mutex.ResourceKey {
	return mutex.ResourceKey{ID: mutex.ResourceID("id-1"), Type: mutex.ResourceType("aggregateA"), TransactionID: mutex.TransactionID("tx-1")}
}
