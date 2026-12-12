package golphin

import (
	"iter"
	"strconv"
)

// Version is the version of an aggregate's event stream.
// The zero value (0) is MinVersion: an uninitialized Version means "not yet
// versioned". Use IsZero to test for it explicitly rather than comparing to 0.
type Version int64

const (
	// MinVersion is the lowest possible version (aggregate not yet versioned).
	MinVersion Version = 0
	// StartVersion is the first effective version of a stream.
	StartVersion Version = 1
)

// IsZero reports whether the version is MinVersion (the aggregate is not yet
// versioned). It is equivalent to v == MinVersion and clearer at call sites.
func (v Version) IsZero() bool { return v == MinVersion }

// NewVersion validates that the version is not negative.
func NewVersion(v int64) (Version, error) {
	if v < 0 {
		return 0, InvalidVersionError{Version: v}
	}
	return Version(v), nil
}

// Inc returns the next version. It never fails.
func (v Version) Inc() Version { return v + 1 }

// Dec returns the previous version. It fails if the result would be negative.
func (v Version) Dec() (Version, error) {
	if v <= MinVersion {
		return v, InvalidVersionError{Version: int64(v - 1)}
	}
	return v - 1, nil
}

// ToInt64 exposes the underlying value.
func (v Version) ToInt64() int64 { return int64(v) }

// String returns the decimal representation.
func (v Version) String() string { return strconv.FormatInt(int64(v), 10) }

// VersionRange is an inclusive range of versions [start, end].
type VersionRange struct {
	start Version
	end   Version
}

// NewVersionRange builds the range. A range with start > end is empty.
func NewVersionRange(start, end Version) VersionRange {
	return VersionRange{start: start, end: end}
}

// Start returns the lower bound.
func (r VersionRange) Start() Version { return r.start }

// End returns the upper bound (inclusive).
func (r VersionRange) End() Version { return r.end }

// Contains reports whether v is within [start, end].
func (r VersionRange) Contains(v Version) bool {
	return v >= r.start && v <= r.end
}

// IsEmpty reports whether the range contains no versions.
func (r VersionRange) IsEmpty() bool { return r.start > r.end }

// All iterates over the versions in the range (ascending).
func (r VersionRange) All() iter.Seq[Version] {
	return func(yield func(Version) bool) {
		for v := r.start; v <= r.end; v++ {
			if !yield(v) {
				return
			}
		}
	}
}
