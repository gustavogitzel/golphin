package eventsourcing

import "errors"

// Configuration errors (returned by the constructors; not runtime errors).
var (
	ErrEventStoreRepositoryRequired = errors.New("eventStoreRepository is required")
	ErrZeroRequired                 = errors.New("zero is required")
)
