package order

import (
	"context"
	"testing"
	"time"

	orderdomain "github.com/gustavogitzel/golphin/example/internal/domain/order"
	"github.com/gustavogitzel/golphin/mutex"
)

// recordingLock records the resource key and ttl it was asked to lock, and
// always succeeds. It lets the test assert the custom lock key derivation.
type recordingLock struct {
	key mutex.ResourceKey
	ttl time.Duration
}

func (l *recordingLock) Lock(_ context.Context, key mutex.ResourceKey, ttl time.Duration) (mutex.LockResult, error) {
	l.key = key
	l.ttl = ttl
	return "locked", nil
}

func (l *recordingLock) Release(_ context.Context, _ mutex.ResourceKey, _ mutex.LockResult) error {
	return nil
}

func TestOrderMutexWithCustomerLockKeysByCustomer(t *testing.T) {
	rec := &recordingLock{}
	m, err := mutex.NewMutex(mutex.MutexConfig{Lock: rec})
	if err != nil {
		t.Fatalf("NewMutex: %v", err)
	}

	var ran bool
	got, err := (OrderMutex{mutex: m}).withCustomerLock(context.Background(), orderdomain.CustomerID("customer-1"), func(_ context.Context) (int, error) {
		ran = true
		return 42, nil
	})
	if err != nil {
		t.Fatalf("withCustomerLock: %v", err)
	}
	if !ran || got != 42 {
		t.Fatalf("block not run: ran=%v got=%d", ran, got)
	}
	if rec.key.ID != mutex.ResourceID("customer-1") {
		t.Fatalf("lock id = %q, want customer-1", rec.key.ID)
	}
	if rec.key.Type != mutex.ResourceType("CUSTOMER") {
		t.Fatalf("lock type = %q, want CUSTOMER", rec.key.Type)
	}
	if rec.ttl != customerLockTTL {
		t.Fatalf("lock ttl = %v, want %v", rec.ttl, customerLockTTL)
	}
}
