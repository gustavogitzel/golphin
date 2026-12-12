package golphintest

import (
	"context"
	"errors"
	"testing"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/commandbus"
	"github.com/gustavogitzel/golphin/eventsourcing"
)

// CommandFixture drives a given/when/expect flow over an event-sourced command
// handler: it pre-loads the aggregate from the given events (replacing the
// handler's Load), collects the produced events (replacing Collect), runs
// the command, and asserts on the outcome.
//
// The handler under test can be built with nil repository/collector/mutex: the
// fixture overrides the load and collect hooks, so those dependencies are never
// invoked.
type CommandFixture[
	ID golphin.AggregateID,
	E golphin.Event,
	A eventsourcing.EventSourcedAggregate[ID, E, A],
	C commandbus.Command,
	R any,
] struct {
	t         *testing.T
	zero      func() A
	handler   *eventsourcing.EventSourcedCommandHandler[C, R, ID, E, A]
	instance  *eventsourcing.EventSourcedInstance[ID, E, A]
	collected []E
	result    R
	err       error
}

// NewCommandFixture builds a fixture around an already-built handler.
func NewCommandFixture[
	ID golphin.AggregateID,
	E golphin.Event,
	A eventsourcing.EventSourcedAggregate[ID, E, A],
	C commandbus.Command,
	R any,
](t *testing.T, zero func() A, handler *eventsourcing.EventSourcedCommandHandler[C, R, ID, E, A]) *CommandFixture[ID, E, A, C, R] {
	t.Helper()
	return &CommandFixture[ID, E, A, C, R]{t: t, zero: zero, handler: handler}
}

// Given pre-loads the aggregate from the events (one event per stream version,
// so the resulting version is len(events)) and wires the handler's load/collect
// hooks to that instance.
func (f *CommandFixture[ID, E, A, C, R]) Given(events ...E) *CommandFixture[ID, E, A, C, R] {
	f.t.Helper()
	root := eventsourcing.ReplayEvents(f.zero(), events)
	instance := eventsourcing.NewEventSourcedInstance(root, golphin.Version(len(events)))
	f.instance = &instance

	f.handler.Load = func(context.Context, C) (*eventsourcing.EventSourcedInstance[ID, E, A], error) {
		return f.instance, nil
	}
	f.handler.Collect = eventsourcing.CommandEventStreamCollector[ID, E]{
		Append: func(_ context.Context, esv golphin.EventStreamVersion[ID, E]) error {
			f.collected = append(f.collected, esv.Events...)
			return nil
		},
		DispatchStream: func(context.Context, golphin.EventStreamVersion[ID, E]) error { return nil },
		DispatchEvents: func(context.Context, golphin.EventStreamVersion[ID, E]) error { return nil },
	}
	return f
}

// When runs the command through the handler, capturing the result and error.
func (f *CommandFixture[ID, E, A, C, R]) When(command C) *CommandFixture[ID, E, A, C, R] {
	f.t.Helper()
	f.result, f.err = f.handler.Handle(context.Background(), command)
	return f
}

// ExpectEvents asserts the collected events equal the expected ones, in order.
// It ignores EventID/OccurredOn and Metadata (the handler injects command
// tracing metadata the test does not assert).
func (f *CommandFixture[ID, E, A, C, R]) ExpectEvents(expected ...E) *CommandFixture[ID, E, A, C, R] {
	f.t.Helper()
	if len(f.collected) != len(expected) {
		f.t.Fatalf("expected %d events, got %d\n got: %v\nwant: %v",
			len(expected), len(f.collected), eventTypes(f.collected), eventTypes(expected))
	}
	for i := range expected {
		if !eventsEqualLoose(f.collected[i], expected[i]) {
			f.t.Fatalf("event[%d] mismatch:\n got: %+v\nwant: %+v", i, f.collected[i], expected[i])
		}
	}
	return f
}

// ExpectNoEvents asserts the command produced no collected events.
func (f *CommandFixture[ID, E, A, C, R]) ExpectNoEvents() *CommandFixture[ID, E, A, C, R] {
	f.t.Helper()
	if len(f.collected) != 0 {
		f.t.Fatalf("expected no events, got %v", eventTypes(f.collected))
	}
	return f
}

// ExpectResult asserts on the command result via a user-supplied assertion.
func (f *CommandFixture[ID, E, A, C, R]) ExpectResult(assert func(R) error) *CommandFixture[ID, E, A, C, R] {
	f.t.Helper()
	if err := assert(f.result); err != nil {
		f.t.Fatalf("result assertion failed: %v", err)
	}
	return f
}

// ExpectError asserts the command failed with the expected error.
func (f *CommandFixture[ID, E, A, C, R]) ExpectError(want error) *CommandFixture[ID, E, A, C, R] {
	f.t.Helper()
	if !errors.Is(f.err, want) {
		f.t.Fatalf("error = %v, want %v", f.err, want)
	}
	return f
}

// ExpectNoError asserts the command succeeded.
func (f *CommandFixture[ID, E, A, C, R]) ExpectNoError() *CommandFixture[ID, E, A, C, R] {
	f.t.Helper()
	if f.err != nil {
		f.t.Fatalf("unexpected error: %v", f.err)
	}
	return f
}

// Result returns the command result for ad-hoc assertions.
func (f *CommandFixture[ID, E, A, C, R]) Result() R { return f.result }

// Err returns the command error for ad-hoc assertions.
func (f *CommandFixture[ID, E, A, C, R]) Err() error { return f.err }

// Instance returns the post-command instance (state + version) for ad-hoc
// assertions.
func (f *CommandFixture[ID, E, A, C, R]) Instance() *eventsourcing.EventSourcedInstance[ID, E, A] {
	return f.instance
}
