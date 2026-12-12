package snapshotstore

// SnapshotStoreID identifies a snapshot store.
type SnapshotStoreID string

// String returns the id value.
func (id SnapshotStoreID) String() string { return string(id) }
