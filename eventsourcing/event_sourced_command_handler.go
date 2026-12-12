package eventsourcing

import (
	"context"
	"reflect"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/commandbus"
	"github.com/gustavogitzel/golphin/tracing"
)

// EventSourcedCommandHandler is the base for event-sourced command handlers: it
// loads the aggregate, runs the domain handleCommand step (which mutates the
// aggregate via its own applyChange), then collects/persists/publishes the
// pending changes.
//
// Optimistic-concurrency conflicts are NOT retried here: an Append conflict
// propagates to the caller (typically the messaging consumer), whose error
// handler retries the message — mirroring Koffee, which has no intra-handler
// retry either.
//
// Load receives the command (not just the id) so a create handler can build a
// fresh aggregate with its create event applied; an update handler loads the
// existing aggregate or fails.
//
// The collect/dispatch step is driven by two hooks:
//   - DispatchingBehavior decides when events are dispatched (before or after the
//     changes are collected/persisted). Defaults to AfterCollectChanges.
//   - DispatchTargets decides which buses receive the events (event stream bus,
//     event bus, or both). Defaults to AllDispatchTargets.
//
// The produced events are tagged with the command metadata
// (generated_by_command_id / generated_by_command_type) before dispatch.
type EventSourcedCommandHandler[
	C commandbus.Command,
	R any,
	ID golphin.AggregateID,
	E golphin.Event,
	A EventSourcedAggregate[ID, E, A],
] struct {
	// Load loads (or creates) the aggregate instance for a command. A create
	// handler returns a fresh instance with its create event applied; an update
	// handler loads the existing aggregate or fails.
	Load func(ctx context.Context, command C) (*EventSourcedInstance[ID, E, A], error)
	// Collect persists and publishes a collected event stream version: Append
	// persists to the event store, DispatchStream/DispatchEvents publish to the
	// event stream / event buses.
	Collect CommandEventStreamCollector[ID, E]
	// HandleCommand applies the business logic. It receives a non-nil instance,
	// mutates it (typically via instance.Mutate with a domain method), and
	// returns the command result.
	HandleCommand func(ctx context.Context, command C, instance *EventSourcedInstance[ID, E, A]) (R, error)
	// Around wraps the handleCommand+collect step with a custom concern (e.g. a
	// domain-level distributed lock). It receives the already-loaded instance so
	// the concern can derive its lock key from the aggregate state. nil means no
	// wrapping.
	Around func(ctx context.Context, command C, instance *EventSourcedInstance[ID, E, A], next func(context.Context) (R, error)) (R, error)
	// DispatchingBehavior decides when the events are dispatched. nil defaults to
	// AfterCollectChanges.
	DispatchingBehavior func(command C) DispatcherBehavior
	// DispatchTargets decides which buses receive the events. nil defaults to
	// AllDispatchTargets.
	DispatchTargets func(command C) EventDispatchTarget
}

// Handle implements commandbus.Handler[C]: load → (around) → handleCommand →
// collect/dispatch. The load happens outside Around so the concern can inspect
// the loaded aggregate before wrapping the mutation/collect step.
func (h *EventSourcedCommandHandler[C, R, ID, E, A]) Handle(ctx context.Context, command C) (R, error) {
	var zero R
	instance, err := h.Load(ctx, command)
	if err != nil {
		return zero, err
	}
	next := func(ctx context.Context) (R, error) {
		return h.handle(ctx, command, instance)
	}
	if h.Around != nil {
		return h.Around(ctx, command, instance, next)
	}
	return next(ctx)
}

func (h *EventSourcedCommandHandler[C, R, ID, E, A]) handle(ctx context.Context, command C, instance *EventSourcedInstance[ID, E, A]) (R, error) {
	var zero R

	result, err := h.HandleCommand(ctx, command, instance)
	if err != nil {
		return zero, err
	}
	if !instance.Root.Changes().HasChanges() {
		return result, nil
	}

	// Drain the pending changes (without persisting/dispatching), tag them with
	// the command metadata, then persist+dispatch per the behavior/targets.
	esv, collected := instance.Drain()
	esv = h.commandMetadata(ctx, command).AppendMetadata(esv)

	if err := h.collectAndDispatch(ctx, esv, command); err != nil {
		return zero, err
	}

	*instance = collected
	return result, nil
}

// collectAndDispatch persists and dispatches the event stream version according
// to the dispatcher behavior (order) and dispatch targets (which buses).
func (h *EventSourcedCommandHandler[C, R, ID, E, A]) collectAndDispatch(ctx context.Context, esv golphin.EventStreamVersion[ID, E], command C) error {
	behavior := AfterCollectChanges
	if h.DispatchingBehavior != nil {
		behavior = h.DispatchingBehavior(command)
	}
	targets := AllDispatchTargets
	if h.DispatchTargets != nil {
		targets = h.DispatchTargets(command)
	}

	if behavior == AfterHandleCommand {
		if err := h.Collect.Dispatch(ctx, esv, targets); err != nil {
			return err
		}
		return h.Collect.Append(ctx, esv)
	}

	if err := h.Collect.Append(ctx, esv); err != nil {
		return err
	}
	return h.Collect.Dispatch(ctx, esv, targets)
}

func (h *EventSourcedCommandHandler[C, R, ID, E, A]) commandMetadata(ctx context.Context, command C) CommandEventStreamMetadata[ID, E] {
	traceID, spanID, _ := tracing.TraceIDsFromContext(ctx)
	return CommandEventStreamMetadata[ID, E]{
		CommandID:     string(command.CommandID()),
		CommandType:   reflect.TypeOf(command).String(),
		CorrelationID: correlationID(ctx, command),
		TriggerUserID: triggerUserID(ctx, command),
		TraceID:       traceID,
		SpanID:        spanID,
	}
}

// correlationID resolves the correlation id for a command: the command's own
// metadata first, then the context (set at the entry point, e.g. HTTP).
func correlationID(ctx context.Context, command commandbus.Command) string {
	if id := golphin.CorrelationIDFromMetadata(command.Metadata()); id != "" {
		return id
	}
	if id, ok := golphin.CorrelationIDFrom(ctx); ok {
		return id
	}
	return ""
}

// triggerUserID resolves the triggering user id for a command: the command's own
// metadata first, then the context (set at the entry point, e.g. HTTP).
func triggerUserID(ctx context.Context, command commandbus.Command) string {
	if id := golphin.TriggerUserIDFromMetadata(command.Metadata()); id != "" {
		return id
	}
	if id, ok := golphin.TriggerUserIDFrom(ctx); ok {
		return id
	}
	return ""
}
