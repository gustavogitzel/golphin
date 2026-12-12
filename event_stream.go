package golphin

import (
	"cmp"
	"slices"
)

// EventStreamVersion is an immutable version of an aggregate's event stream.
type EventStreamVersion[ID AggregateID, E Event] struct {
	AggregateID ID
	Version     Version
	Events      []E
}

// EventStream is an immutable, ordered collection of EventStreamVersion
// belonging to the same aggregate. Versions are kept in ascending order at
// insertion time, so Versions never needs to sort.
type EventStream[ID AggregateID, E Event] struct {
	aggregateID ID
	versions    []EventStreamVersion[ID, E]
}

// NewEventStream creates an empty stream for the aggregate.
func NewEventStream[ID AggregateID, E Event](id ID) EventStream[ID, E] {
	return EventStream[ID, E]{aggregateID: id}
}

// AggregateID returns the aggregate id of the stream.
func (s EventStream[ID, E]) AggregateID() ID { return s.aggregateID }

// TotalEvents sums the events across all versions.
func (s EventStream[ID, E]) TotalEvents() int {
	total := 0
	for _, v := range s.versions {
		total += len(v.Events)
	}
	return total
}

// Contains reports whether the stream has the given version. The slice is kept
// sorted, so this is a binary search.
func (s EventStream[ID, E]) Contains(version Version) bool {
	_, found := slices.BinarySearchFunc(s.versions, version, func(v EventStreamVersion[ID, E], t Version) int {
		return cmp.Compare(v.Version, t)
	})
	return found
}

// Versions returns the versions in ascending order.
func (s EventStream[ID, E]) Versions() []EventStreamVersion[ID, E] {
	return slices.Clone(s.versions)
}

// Add returns a new stream including esv, validating that it belongs to the same
// aggregate. An existing version is replaced; a new version is inserted in
// ascending position. Inserting (rather than rejecting) out-of-order versions
// keeps multi-store merges working, where a lower-priority store may back-fill
// earlier versions.
//
// The common case is a monotonic append (a version greater than the last): it
// takes a copy-on-write fast path (clone + append) that avoids the binary search
// and the O(n) shift of an out-of-order insert. Back-fill (out-of-order, or a
// version already present) falls back to the search+insert path.
func (s EventStream[ID, E]) Add(esv EventStreamVersion[ID, E]) (EventStream[ID, E], error) {
	if esv.AggregateID.String() != s.aggregateID.String() {
		return s, ErrAggregateIDMismatch
	}

	// Fast path: monotonic append.
	if n := len(s.versions); n == 0 || esv.Version > s.versions[n-1].Version {
		versions := slices.Clone(s.versions)
		versions = append(versions, esv)
		return EventStream[ID, E]{aggregateID: s.aggregateID, versions: versions}, nil
	}

	// Slow path: out-of-order version (back-fill) or an already-present version.
	out := EventStream[ID, E]{aggregateID: s.aggregateID, versions: slices.Clone(s.versions)}
	i, found := slices.BinarySearchFunc(s.versions, esv.Version, func(v EventStreamVersion[ID, E], t Version) int {
		return cmp.Compare(v.Version, t)
	})
	if found {
		out.versions[i] = esv
	} else {
		out.versions = slices.Insert(out.versions, i, esv)
	}
	return out, nil
}

// Remove returns a new stream without the given version.
func (s EventStream[ID, E]) Remove(version Version) EventStream[ID, E] {
	out := EventStream[ID, E]{aggregateID: s.aggregateID}
	for _, v := range s.versions {
		if v.Version != version {
			out.versions = append(out.versions, v)
		}
	}
	return out
}
