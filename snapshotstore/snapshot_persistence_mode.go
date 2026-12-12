package snapshotstore

// SnapshotPersistenceMode describes how snapshots are persisted by a
// SnapshotRepository.
type SnapshotPersistenceMode int

const (
	// AllVersions keeps every snapshot version.
	AllVersions SnapshotPersistenceMode = iota
	// LatestVersion keeps only the latest snapshot per aggregate.
	LatestVersion
)

// String returns the mode name.
func (m SnapshotPersistenceMode) String() string {
	switch m {
	case AllVersions:
		return "ALL_VERSIONS"
	case LatestVersion:
		return "LATEST_VERSION"
	default:
		return "UNKNOWN"
	}
}
