package commandbus

import (
	"context"
	"time"

	"github.com/gustavogitzel/golphin"
)

type testAggregateID string

func (id testAggregateID) String() string { return string(id) }

type testCommand struct {
	aggregateID golphin.AggregateID
	commandID   CommandID
	createdOn   time.Time
	metadata    map[string]string
}

func (c testCommand) AggregateID() golphin.AggregateID { return c.aggregateID }
func (c testCommand) CommandID() CommandID             { return c.commandID }
func (c testCommand) CreatedOn() time.Time             { return c.createdOn }
func (c testCommand) Metadata() map[string]string      { return c.metadata }

func newTestCommand(aggregateID golphin.AggregateID) testCommand {
	return testCommand{
		aggregateID: aggregateID,
		commandID:   NewCommandID(),
		createdOn:   time.Now(),
		metadata:    map[string]string{},
	}
}

type stubDispatcher struct {
	dispatched []DispatchedCommand
	result     any
	err        error
}

func (d *stubDispatcher) Dispatch(_ context.Context, command DispatchedCommand) error {
	d.dispatched = append(d.dispatched, command)
	return d.err
}

func (d *stubDispatcher) DispatchAndReturn(_ context.Context, command DispatchedCommand) (any, error) {
	d.dispatched = append(d.dispatched, command)
	return d.result, d.err
}

type stubHandler struct {
	handled []testCommand
	result  any
	err     error
}

func (h *stubHandler) Handle(_ context.Context, command testCommand) (any, error) {
	h.handled = append(h.handled, command)
	return h.result, h.err
}

type stubAggregateRegistry struct {
	metadataByName map[string]golphin.AggregateMetadata
	err            error
}

func newStubRegistry() *stubAggregateRegistry {
	return &stubAggregateRegistry{
		metadataByName: map[string]golphin.AggregateMetadata{"order": {Name: "order"}},
	}
}

func (r *stubAggregateRegistry) FindByName(name string) (golphin.AggregateMetadata, error) {
	if r.err != nil {
		return golphin.AggregateMetadata{}, r.err
	}
	if m, ok := r.metadataByName[name]; ok {
		return m, nil
	}
	return golphin.AggregateMetadata{}, golphin.AggregateMetadataNotFoundError{Name: name}
}

func (r *stubAggregateRegistry) FindByAggregateID(id golphin.AggregateID) (golphin.AggregateMetadata, error) {
	if r.err != nil {
		return golphin.AggregateMetadata{}, r.err
	}
	return r.FindByName("order")
}

type countingDispatcherMiddleware struct {
	calls int
}

func (m *countingDispatcherMiddleware) Wrap(next DispatchFunc) DispatchFunc {
	return func(ctx context.Context, command DispatchedCommand) (any, error) {
		m.calls++
		return next(ctx, command)
	}
}

type countingHandlerMiddleware struct {
	calls int
}

func (m *countingHandlerMiddleware) Wrap(next HandleFunc) HandleFunc {
	return func(ctx context.Context, command HandledCommand) (any, error) {
		m.calls++
		return next(ctx, command)
	}
}
