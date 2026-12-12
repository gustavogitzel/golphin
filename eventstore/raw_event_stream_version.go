package eventstore

import (
	"bytes"
	"time"

	"github.com/gustavogitzel/golphin"
)

// RawEventStreamVersion is the serialized form of an EventStreamVersion as
// persisted by an EventStreamRepository. It is the contract between the event
// store and its repository.
type RawEventStreamVersion struct {
	StreamID             golphin.AggregateKey
	Version              golphin.Version
	Schema               string
	Data                 []byte
	TotalEvents          int
	FirstEventOccurredOn time.Time
	LastEventOccurredOn  time.Time
}

// Equal reports whether r and other hold the same value (Data compared
// byte-by-byte). Nil and empty Data compare equal.
func (r RawEventStreamVersion) Equal(other RawEventStreamVersion) bool {
	return r.StreamID == other.StreamID &&
		r.Version == other.Version &&
		r.Schema == other.Schema &&
		bytes.Equal(r.Data, other.Data) &&
		r.TotalEvents == other.TotalEvents &&
		r.FirstEventOccurredOn.Equal(other.FirstEventOccurredOn) &&
		r.LastEventOccurredOn.Equal(other.LastEventOccurredOn)
}
