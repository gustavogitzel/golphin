package order

import (
	"context"
	"time"

	orderdomain "github.com/gustavogitzel/golphin/example/internal/domain/order"
	"github.com/gustavogitzel/golphin/mutex"
)

// customerLockTTL is the validity of the customer-scoped lock.
const customerLockTTL = 10 * time.Second

// customerLockType identifies the customer resource in the distributed lock.
const customerLockType = mutex.ResourceType("CUSTOMER")

// OrderMutex wraps the distributed Mutex and derives a custom lock key from a
// customeroperations on the same customer
// serialize even across different orders, while the aggregate lock (aggregateId)
// is applied separately by the command bus middleware.
type OrderMutex struct {
	mutex *mutex.Mutex
}

// withCustomerLock runs block inside a lock keyed by the customer (ResourceType
// fixed, ResourceID = customer id), the Go withPaymentSourceLock.
func (m OrderMutex) withCustomerLock[R any](ctx context.Context, customerID orderdomain.CustomerID, block func(context.Context) (R, error)) (R, error) {
	key := mutex.NewResourceKey(mutex.ResourceID(customerID.String()), customerLockType)
	return mutex.WithLock(ctx, m.mutex, key, customerLockTTL, block)
}
