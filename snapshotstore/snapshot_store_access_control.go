package snapshotstore

// SnapshotStoreAccessControl declares the read and write access modes of a
// store.
type SnapshotStoreAccessControl struct {
	Read  SnapshotStoreReadAccessMode
	Write SnapshotStoreWriteAccessMode
}

// SnapshotStoreReadAccessMode is the read access configuration of a store.
type SnapshotStoreReadAccessMode struct {
	Policy       SnapshotStoreReadAccessPolicy
	AllowFailure bool
	Rewrite      SnapshotStoreRewriteAccessMode
}

// SnapshotStoreWriteAccessMode is the write access configuration of a store.
type SnapshotStoreWriteAccessMode struct {
	Policy       SnapshotStoreWriteAccessPolicy
	AllowFailure bool
}

// SnapshotStoreRewriteAccessMode is the rewrite access configuration of a store.
type SnapshotStoreRewriteAccessMode struct {
	Policy       SnapshotStoreRewriteAccessPolicy
	AllowFailure bool
}
