package mutex

import (
	"fmt"

	"uuid"
)

// ResourceID identifies the resource being locked.
type ResourceID string

// ResourceType is the type (category) of the resource being locked.
type ResourceType string

// TransactionID identifies a specific lock attempt. It is the token used to
// guarantee that only the same attempt releases the lock.
type TransactionID string

// NewTransactionID generates a new TransactionID (UUID v4).
func NewTransactionID() TransactionID {
	return TransactionID(uuid.NewV4().String())
}

// String returns the transaction id value.
func (t TransactionID) String() string { return string(t) }

// ResourceKey uniquely identifies a lock: the resource id, its type, and the
// transaction id of this specific lock attempt.
type ResourceKey struct {
	ID            ResourceID
	Type          ResourceType
	TransactionID TransactionID
}

// NewResourceKey builds a ResourceKey with a fresh transaction id.
func NewResourceKey(id ResourceID, resourceType ResourceType) ResourceKey {
	return ResourceKey{ID: id, Type: resourceType, TransactionID: NewTransactionID()}
}

// String renders the resource key for logging.
func (k ResourceKey) String() string {
	return fmt.Sprintf("ResourceKey{id=%s, type=%s, transactionId=%s}", k.ID, k.Type, k.TransactionID)
}
