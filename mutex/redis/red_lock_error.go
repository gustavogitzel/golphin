package redis

import "fmt"

// RedLockLockError occurs when the lock cannot be acquired because too many
// nodes are already locked with the same key.
type RedLockLockError struct {
	ConsistencyLevel string
	AvailableNodes   int
}

func (e RedLockLockError) Error() string {
	return fmt.Sprintf("The available nodes (%d) to lock is less than consistency level (%s) allowed.", e.AvailableNodes, e.ConsistencyLevel)
}

// RedLockReleaseError occurs when the lock could not be released from every
// node that acquired it.
type RedLockReleaseError struct {
	ReleasedNodes int
	TotalNodes    int
}

func (e RedLockReleaseError) Error() string {
	return fmt.Sprintf("The number of nodes that released the key (%d) is less than the total number of nodes (%d).", e.ReleasedNodes, e.TotalNodes)
}

// RedLockUnavailableConnectionError occurs when the lock cannot be acquired
// because too many nodes present connection problems.
type RedLockUnavailableConnectionError struct {
	ConsistencyLevel string
	AvailableNodes   int
	UnavailableNodes int
}

func (e RedLockUnavailableConnectionError) Error() string {
	return fmt.Sprintf("The available nodes (%d) to lock is less than consistency level (%s) allowed and the number of nodes presents problems to connect on redis is (%d).", e.AvailableNodes, e.ConsistencyLevel, e.UnavailableNodes)
}
