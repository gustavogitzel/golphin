package snapshotbus

import "fmt"

// SnapshotDispatcherNotFoundError occurs when no dispatcher matches an aggregate
// root type.
type SnapshotDispatcherNotFoundError struct {
	AggregateType string
}

func (e SnapshotDispatcherNotFoundError) Error() string {
	return fmt.Sprintf("snapshot dispatcher not found for aggregate %q", e.AggregateType)
}

// SnapshotHandlerNotFoundError occurs when no handler matches an aggregate root
// type.
type SnapshotHandlerNotFoundError struct {
	AggregateType string
}

func (e SnapshotHandlerNotFoundError) Error() string {
	return fmt.Sprintf("snapshot handler not found for aggregate %q", e.AggregateType)
}
