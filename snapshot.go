package golphin

import "time"

// AggregateSnapshot is a snapshot of an aggregate at a version.
type AggregateSnapshot[ID AggregateID, A AggregateRoot[ID]] struct {
	Root    A
	Version Version
	TakenOn time.Time
}

// TakeSnapshot converts an AggregateInstance into an AggregateSnapshot.
func TakeSnapshot[ID AggregateID, A AggregateRoot[ID]](i AggregateInstance[ID, A]) AggregateSnapshot[ID, A] {
	return AggregateSnapshot[ID, A]{
		Root:    i.Root,
		Version: i.Version,
		TakenOn: time.Now(),
	}
}
