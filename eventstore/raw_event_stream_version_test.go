package eventstore

import (
	"testing"
	"time"

	"github.com/gustavogitzel/golphin"
)

func TestRawEventStreamVersionEqual(t *testing.T) {
	now := time.Now()
	a := RawEventStreamVersion{
		StreamID:             golphin.AggregateKey{AggregateType: "test", AggregateID: "a"},
		Version:              golphin.Version(1),
		Schema:               "schema",
		Data:                 []byte{1, 2, 3},
		TotalEvents:          2,
		FirstEventOccurredOn: now,
		LastEventOccurredOn:  now,
	}
	b := a
	if !a.Equal(b) {
		t.Fatal("Equal must be true for identical values")
	}

	b.Data = []byte{1, 2, 4}
	if a.Equal(b) {
		t.Fatal("Equal must be false when Data differs")
	}
}

func TestRawEventStreamVersionEqualNilData(t *testing.T) {
	a := RawEventStreamVersion{Data: nil}
	b := RawEventStreamVersion{Data: []byte{}}
	if !a.Equal(b) {
		t.Fatal("nil and empty Data must compare equal")
	}
}
