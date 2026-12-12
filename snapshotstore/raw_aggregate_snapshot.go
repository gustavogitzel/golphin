package snapshotstore

import (
	"bytes"
	"time"

	"github.com/gustavogitzel/golphin"
)

// RawAggregateSnapshot is the serialized form of an AggregateSnapshot as
// persisted by a SnapshotRepository. It is the contract between the snapshot
// store and its repository.
type RawAggregateSnapshot struct {
	SnapshotID golphin.AggregateKey
	Version    golphin.Version
	Schema     string
	Data       []byte
	TakenOn    time.Time
}

// Equal reports whether r and other hold the same value (Data compared
// byte-by-byte). Nil and empty Data compare equal.
func (r RawAggregateSnapshot) Equal(other RawAggregateSnapshot) bool {
	return r.SnapshotID == other.SnapshotID &&
		r.Version == other.Version &&
		r.Schema == other.Schema &&
		bytes.Equal(r.Data, other.Data) &&
		r.TakenOn.Equal(other.TakenOn)
}
