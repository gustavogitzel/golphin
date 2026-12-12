package redis

import "fmt"

// ConsistencyLevel is the minimum number of Redis nodes that must acquire the
// lock for it to be considered acquired.
type ConsistencyLevel int

const (
	// All requires every node to acquire the lock.
	All ConsistencyLevel = 1
	// Quorum requires a majority (total/2 + 1) of the nodes to acquire the lock.
	Quorum ConsistencyLevel = 2
)

// IsAvailable reports whether the given number of available connections meets
// the consistency level against the total number of connections.
func (c ConsistencyLevel) IsAvailable(available, total int) bool {
	switch c {
	case All:
		return available == total
	case Quorum:
		return available >= total/2+1
	default:
		return false
	}
}

// String returns the level name, matching the enum name.
func (c ConsistencyLevel) String() string {
	switch c {
	case All:
		return "ALL"
	case Quorum:
		return "QUORUM"
	default:
		return fmt.Sprintf("ConsistencyLevel(%d)", int(c))
	}
}
