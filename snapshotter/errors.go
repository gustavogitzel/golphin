package snapshotter

import (
	"errors"
	"fmt"
)

// ThresholdNotFoundError occurs when no threshold is registered for an
// aggregate root type.
type ThresholdNotFoundError struct {
	AggregateName string
}

func (e ThresholdNotFoundError) Error() string {
	return fmt.Sprintf("no snapshot threshold found for aggregate root type %q", e.AggregateName)
}

// Configuration errors (returned by the constructors; not runtime errors).
var (
	ErrAggregateNameRequired         = errors.New("aggregateName must not be empty")
	ErrEventStoreRegistryRequired    = errors.New("eventStoreRegistry must be configured")
	ErrSnapshotStoreRegistryRequired = errors.New("snapshotStoreRegistry must be configured")
	ErrAggregateRegistryRequired     = errors.New("aggregateRegistry must be configured")
	ErrNoThresholds                  = errors.New("thresholds cannot be empty")
)
