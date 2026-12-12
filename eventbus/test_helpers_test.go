package eventbus

import (
	"context"
	"reflect"
	"time"

	"github.com/gustavogitzel/golphin"
)

type testAggregateID string

func (id testAggregateID) String() string { return string(id) }

type testEvent struct {
	aggregateID golphin.AggregateID
	eventID     golphin.EventID
	occurredOn  time.Time
	metadata    map[string]string
}

func (e testEvent) AggregateID() golphin.AggregateID { return e.aggregateID }
func (e testEvent) EventID() golphin.EventID         { return e.eventID }
func (e testEvent) OccurredOn() time.Time            { return e.occurredOn }
func (e testEvent) Metadata() map[string]string      { return e.metadata }

func newTestEvent(aggregateID golphin.AggregateID) testEvent {
	return testEvent{
		aggregateID: aggregateID,
		eventID:     golphin.NewEventID(),
		occurredOn:  time.Now(),
		metadata:    map[string]string{},
	}
}

type stubDispatcher struct {
	dispatched []DispatchedEvent
	err        error
}

func (d *stubDispatcher) Dispatch(_ context.Context, event DispatchedEvent) error {
	d.dispatched = append(d.dispatched, event)
	return d.err
}

type stubHandler struct {
	handled []golphin.Event
	err     error
}

func (h *stubHandler) Handle(_ context.Context, event golphin.Event) error {
	h.handled = append(h.handled, event)
	return h.err
}

type stubAggregateRegistry struct {
	metadataByName map[string]golphin.AggregateMetadata
	err            error
}

func newStubRegistry() *stubAggregateRegistry {
	return &stubAggregateRegistry{
		metadataByName: map[string]golphin.AggregateMetadata{"order": {Name: "order", IDType: reflect.TypeOf(testAggregateID(""))}},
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
