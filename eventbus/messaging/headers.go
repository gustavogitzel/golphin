package messaging

// Event stream message header names. The single-event dispatcher/handler use
// AggregateIDHeader only; the stream variants add the aggregate version.
const (
	AggregateIDHeader      = "X-Golphin-Aggregate-Id"
	AggregateVersionHeader = "X-Golphin-Aggregate-Version"
)
