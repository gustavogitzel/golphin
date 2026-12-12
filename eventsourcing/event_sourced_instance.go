package eventsourcing

import (
	"context"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/tracing"
	"go.opentelemetry.io/otel/attribute"
)

// EventSourcedInstance is the envelope of a loaded event-sourced aggregate:
// root, version and loaded stream. Pending changes live on the root (via its
// embedded Root).
type EventSourcedInstance[ID golphin.AggregateID, E golphin.Event, A EventSourcedAggregate[ID, E, A]] struct {
	Root              A
	Version           golphin.Version
	LoadedEventStream golphin.EventStream[ID, E]
}

// NewEventSourcedInstance builds an instance with an empty loaded stream.
func NewEventSourcedInstance[ID golphin.AggregateID, E golphin.Event, A EventSourcedAggregate[ID, E, A]](root A, version golphin.Version) EventSourcedInstance[ID, E, A] {
	return EventSourcedInstance[ID, E, A]{
		Root:              root,
		Version:           version,
		LoadedEventStream: golphin.NewEventStream[ID, E](root.ID()),
	}
}

// Replay folds the given stream over the root (deriving state via Mutate),
// updating version and accumulating the loaded stream.
func (i EventSourcedInstance[ID, E, A]) Replay(ctx context.Context, stream golphin.EventStream[ID, E]) EventSourcedInstance[ID, E, A] {
	ctx, span := tracing.StartSpan(ctx, "aggregate.replay",
		attribute.String("aggregate_id", stream.AggregateID().String()),
		attribute.Int("events", stream.TotalEvents()),
	)
	defer span.End()

	root := i.Root
	version := i.Version
	loaded := i.LoadedEventStream
	for _, esv := range stream.Versions() {
		root = ReplayEvents(root, esv.Events)
		version = esv.Version
		loaded, _ = loaded.Add(esv)
	}
	return EventSourcedInstance[ID, E, A]{Root: root, Version: version, LoadedEventStream: loaded}
}

// Mutate applies a transformation to the root, preserving version and loaded
// stream. The domain uses it to apply command changes (e.g. root.Create(amount)).
func (i EventSourcedInstance[ID, E, A]) Mutate(transform func(A) A) EventSourcedInstance[ID, E, A] {
	return EventSourcedInstance[ID, E, A]{
		Root:              transform(i.Root),
		Version:           i.Version,
		LoadedEventStream: i.LoadedEventStream,
	}
}

// CollectChanges is the synchronous sugar over Drain: it drains the root's
// pending changes and hands the resulting EventStreamVersion to the collector.
// Prefer Drain for anything that needs to persist/dispatch itself (see the
// command handler); CollectChanges is the convenience path for a simple
// "collect now" flow.
func (i EventSourcedInstance[ID, E, A]) CollectChanges(ctx context.Context, collector golphin.EventStreamCollector[ID, E]) (EventSourcedInstance[ID, E, A], error) {
	if !i.Root.Changes().HasChanges() {
		return i, nil
	}
	esv, out := i.Drain()
	if err := collector(ctx, esv); err != nil {
		return i, err
	}
	return out, nil
}

// Drain removes the root's pending changes, returning them as an
// EventStreamVersion of the next version together with the advanced instance
// (version advanced, loaded stream accumulated, root cleared). It is the
// primary way to collect changes: it does NOT persist or dispatch — the caller
// decides when/where (CollectChanges is the sugar that hands the version to a
// collector for you).
func (i EventSourcedInstance[ID, E, A]) Drain() (golphin.EventStreamVersion[ID, E], EventSourcedInstance[ID, E, A]) {
	events, root := DrainChanges(i.Root)
	esv := golphin.EventStreamVersion[ID, E]{
		AggregateID: root.ID(),
		Version:     i.Version.Inc(),
		Events:      events,
	}
	loaded, _ := i.LoadedEventStream.Add(esv)
	return esv, EventSourcedInstance[ID, E, A]{
		Root:              root,
		Version:           esv.Version,
		LoadedEventStream: loaded,
	}
}
