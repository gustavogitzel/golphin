// Package golphintest provides BDD-style test fixtures for the golphin
// framework: AggregateFixture (given/when/expect on an event-sourced aggregate)
// and CommandFixture (given/when/expect on an event-sourced command handler).
//
// They mirror Axon's AggregateTestFixture: the fixtures own the replay/reset/
// drain plumbing (the boilerplate that every aggregate test repeats), so a test
// reads as a sequence of intents instead of mechanics.
package golphintest

import (
	"reflect"
	"strings"
	"testing"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventsourcing"
)

// AggregateFixture drives a given/when/expect flow over a single aggregate. It
// replays the given events (Given), runs a domain mutation (When) draining the
// pending changes, and asserts on the produced events/state.
type AggregateFixture[ID golphin.AggregateID, E golphin.Event, A eventsourcing.EventSourcedAggregate[ID, E, A]] struct {
	t      *testing.T
	zero   func() A
	root   A
	events []E
}

// NewAggregateFixture builds a fixture for the aggregate described by zero (the
// empty root the first event mutates into its initial state).
func NewAggregateFixture[ID golphin.AggregateID, E golphin.Event, A eventsourcing.EventSourcedAggregate[ID, E, A]](t *testing.T, zero func() A) *AggregateFixture[ID, E, A] {
	t.Helper()
	return &AggregateFixture[ID, E, A]{t: t, zero: zero}
}

// Given replays the events onto a fresh aggregate, establishing the "given"
// state. It must be called before When.
func (f *AggregateFixture[ID, E, A]) Given(events ...E) *AggregateFixture[ID, E, A] {
	f.t.Helper()
	f.root = eventsourcing.ReplayEvents(f.zero(), events)
	return f
}

// When runs the domain mutation and drains the resulting pending changes into
// the fixture (so ExpectEvents sees exactly what the mutation produced). The
// mutation is a domain method (e.g. func(o Order) Order { return o.Pay() }).
func (f *AggregateFixture[ID, E, A]) When(mutate func(A) A) *AggregateFixture[ID, E, A] {
	f.t.Helper()
	f.root = mutate(f.root)
	f.events, f.root = eventsourcing.DrainChanges(f.root)
	return f
}

// ExpectEvents asserts the produced events equal the expected ones, in order.
// Framework-assigned identity/timestamp fields (EventID, OccurredOn) are ignored
// — the assertion is about the business payload.
func (f *AggregateFixture[ID, E, A]) ExpectEvents(expected ...E) *AggregateFixture[ID, E, A] {
	f.t.Helper()
	if len(f.events) != len(expected) {
		f.t.Fatalf("expected %d events, got %d\n got: %v\nwant: %v",
			len(expected), len(f.events), eventTypes(f.events), eventTypes(expected))
	}
	for i := range expected {
		if !eventsEqual(f.events[i], expected[i]) {
			f.t.Fatalf("event[%d] mismatch:\n got: %+v\nwant: %+v", i, f.events[i], expected[i])
		}
	}
	return f
}

// ExpectNoEvents asserts the mutation produced no pending changes.
func (f *AggregateFixture[ID, E, A]) ExpectNoEvents() *AggregateFixture[ID, E, A] {
	f.t.Helper()
	if len(f.events) != 0 {
		f.t.Fatalf("expected no events, got %v", eventTypes(f.events))
	}
	return f
}

// ExpectState asserts on the post-mutation root via a user-supplied assertion.
// It returns the error verbatim (typical for shouldBe-style helpers).
func (f *AggregateFixture[ID, E, A]) ExpectState(assert func(A) error) *AggregateFixture[ID, E, A] {
	f.t.Helper()
	if err := assert(f.root); err != nil {
		f.t.Fatalf("state assertion failed: %v", err)
	}
	return f
}

// State returns the post-mutation root for ad-hoc assertions.
func (f *AggregateFixture[ID, E, A]) State() A { return f.root }

// Events returns the produced events for ad-hoc assertions.
func (f *AggregateFixture[ID, E, A]) Events() []E { return f.events }

// --- event comparison ---

func eventTypes[E any](events []E) []string {
	out := make([]string, len(events))
	for i, e := range events {
		if any(e) == nil {
			out[i] = "<nil>"
			continue
		}
		out[i] = reflect.TypeOf(e).String()
	}
	return out
}

// eventsEqual reports whether two events hold the same business value: same
// concrete type and equal payloads, ignoring the framework-assigned identity
// (EventID) and timestamp (OccurredOn) fields.
func eventsEqual(a, b any) bool {
	return reflect.TypeOf(a) == reflect.TypeOf(b) &&
		reflect.DeepEqual(normalizeEvent(a, false), normalizeEvent(b, false))
}

// eventsEqualLoose is eventsEqual that also ignores Metadata — used by the
// command fixture, where the handler injects command tracing metadata the test
// does not assert.
func eventsEqualLoose(a, b any) bool {
	return reflect.TypeOf(a) == reflect.TypeOf(b) &&
		reflect.DeepEqual(normalizeEvent(a, true), normalizeEvent(b, true))
}

// normalizeEvent returns a deep copy of v with the technical event fields
// (EventID, OccurredOn — matched case-insensitively by name) zeroed, recursively.
// When ignoreMetadata is true, Metadata is zeroed too. Unexported fields are
// left as their zero value (not part of the business payload).
func normalizeEvent(v any, ignoreMetadata bool) any {
	return normalizeValue(reflect.ValueOf(v), ignoreMetadata).Interface()
}

func normalizeValue(rv reflect.Value, ignoreMetadata bool) reflect.Value {
	if !rv.IsValid() {
		return rv
	}
	switch rv.Kind() {
	case reflect.Ptr:
		if rv.IsNil() {
			return rv
		}
		out := reflect.New(rv.Type().Elem())
		out.Elem().Set(normalizeValue(rv.Elem(), ignoreMetadata))
		return out
	case reflect.Struct:
		out := reflect.New(rv.Type()).Elem()
		for i := 0; i < rv.NumField(); i++ {
			f := rv.Type().Field(i)
			if !out.Field(i).CanSet() {
				continue // unexported: skip
			}
			if isIgnoredField(f.Name, ignoreMetadata) {
				out.Field(i).Set(reflect.Zero(f.Type))
				continue
			}
			out.Field(i).Set(normalizeValue(rv.Field(i), ignoreMetadata))
		}
		return out
	case reflect.Slice:
		if rv.IsNil() {
			return rv
		}
		out := reflect.MakeSlice(rv.Type(), rv.Len(), rv.Len())
		for i := 0; i < rv.Len(); i++ {
			out.Index(i).Set(normalizeValue(rv.Index(i), ignoreMetadata))
		}
		return out
	case reflect.Map:
		if rv.IsNil() {
			return rv
		}
		out := reflect.MakeMap(rv.Type())
		iter := rv.MapRange()
		for iter.Next() {
			out.SetMapIndex(iter.Key(), iter.Value())
		}
		return out
	default:
		return rv
	}
}

func isIgnoredField(name string, ignoreMetadata bool) bool {
	switch strings.ToLower(name) {
	case "eventid", "occurredon":
		return true
	case "metadata":
		return ignoreMetadata
	default:
		return false
	}
}
