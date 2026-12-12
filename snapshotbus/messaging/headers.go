// Package messaging bridges the snapshot bus with the messaging core: snapshots
// are published as messages and consumed back into handled snapshots.
package messaging

// Snapshot message header names. The new/legacy header split is collapsed
// to a single header per concept, mirroring the event bus messaging module.
const (
	// AggregateIDHeader carries the aggregate key of the snapshot.
	AggregateIDHeader = "X-Golphin-Aggregate-Id"
	// AggregateVersionHeader carries the aggregate version of the snapshot.
	AggregateVersionHeader = "X-Golphin-Aggregate-Version"
	// TakenOnHeader carries the snapshot TakenOn epoch millis.
	TakenOnHeader = "X-Golphin-Taken-On"
)
