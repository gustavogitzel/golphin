package eventstore

import (
	"errors"
	"testing"

	"github.com/gustavogitzel/golphin"
)

func key() golphin.AggregateKey {
	return golphin.AggregateKey{AggregateType: "test", AggregateID: "agg-1"}
}

func TestErrorMessages(t *testing.T) {
	cases := []struct {
		err  error
		want string
	}{
		{EventStoreMismatchError{StreamID: key()}, "no matching event store found for 'test:agg-1'"},
		{EventStoreNotFoundError{ID: "s1"}, "no event store found for id 's1'"},
		{EventStoreUnsupportedAggregateError{ID: "s1", AggregateName: "order"}, "event store s1 does not support aggregate 'order'"},
		{EventStoreWriteAccessControlError{ID: "s1", StreamID: key(), Policy: EventStoreWriteAccessPolicyNever}, "event stream test:agg-1 cannot be written because the event store s1 has write access control configured as NEVER"},
		{EventStoreReadAccessControlError{ID: "s1", StreamID: key(), Policy: EventStoreReadAccessPolicyNever}, "event stream test:agg-1 cannot be read because the event store s1 has read access control configured as NEVER"},
		{EventStoreOptimisticConcurrencyError{StreamID: key(), CurrentVersion: 5}, "concurrent modification error when appending events to stream test:agg-1. current version: 5"},
		{EventStoreConcurrencyError{ID: "s1", StreamID: key(), ExpectedVersion: 0, CurrentVersion: 5}, "concurrent modification error when appending events to stream test:agg-1 using event store s1, expected version: 0, actual: 5"},
	}
	for _, c := range cases {
		if got := c.err.Error(); got != c.want {
			t.Fatalf("Error() = %q, want %q", got, c.want)
		}
	}
}

func TestConcurrencyErrorUnwrap(t *testing.T) {
	cause := errors.New("boom")
	oc := EventStoreOptimisticConcurrencyError{StreamID: key(), CurrentVersion: 5, Cause: cause}
	if !errors.Is(oc, cause) {
		t.Fatal("OptimisticConcurrencyError must unwrap to its cause")
	}

	ce := EventStoreConcurrencyError{ID: "s1", StreamID: key(), Cause: oc}
	if !errors.Is(ce, oc) {
		t.Fatal("ConcurrencyError must unwrap to the optimistic error")
	}
	if !errors.Is(ce, cause) {
		t.Fatal("ConcurrencyError must unwrap to the root cause")
	}
	if !errors.Is(ce, golphin.ErrConcurrencyConflict) {
		t.Fatal("ConcurrencyError must unwrap to golphin.ErrConcurrencyConflict")
	}
}

func TestSerializerDeserializerErrorUnwrap(t *testing.T) {
	cause := errors.New("boom")
	serr := EventStoreSerializerError{StreamID: key(), Cause: cause}
	if !errors.Is(serr, cause) {
		t.Fatal("SerializerError must unwrap")
	}
	derr := EventStoreDeserializerError{StreamID: key(), Schema: "s", Cause: cause}
	if !errors.Is(derr, cause) {
		t.Fatal("DeserializerError must unwrap")
	}
}
