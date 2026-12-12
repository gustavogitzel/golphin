package order

import (
	"context"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventbus"
	eventbusstore "github.com/gustavogitzel/golphin/eventbus/eventstore"
	"github.com/gustavogitzel/golphin/eventstore"
	orderdomain "github.com/gustavogitzel/golphin/example/internal/domain/order"
)

// InternalizerEventStreamHandler persists an event stream version to the event
// store, then re-dispatches each event tagged with "internalized"="true" through
// the event bus.
type InternalizerEventStreamHandler struct {
	persist  *eventbusstore.EventStoreEventStreamHandler[orderdomain.OrderID, orderdomain.OrderEvent]
	eventBus eventbus.EventBus
}

// NewInternalizerEventStreamHandler builds the internalizer handler.
func NewInternalizerEventStreamHandler(
	eventStoreRegistry *eventstore.EventStoreRegistry,
	eventBus eventbus.EventBus,
) *InternalizerEventStreamHandler {
	return &InternalizerEventStreamHandler{
		persist:  eventbusstore.NewEventStoreEventStreamHandler[orderdomain.OrderID, orderdomain.OrderEvent](eventStoreRegistry),
		eventBus: eventBus,
	}
}

// Handle persists the stream, then re-dispatches each event tagged with
// "internalized"="true" (immutably, via golphin.MutableMetadataEvent).
// The re-dispatched event is the same logical event as the source, so its
// correlation_id/causation_id (set by the command handler) are preserved by
// AppendMetadata. A handler that produces a NEW event/command should call
// golphin.PropagateCausation(source, target) instead.
func (h *InternalizerEventStreamHandler) Handle(ctx context.Context, esv golphin.EventStreamVersion[orderdomain.OrderID, orderdomain.OrderEvent]) error {
	if err := h.persist.Handle(ctx, esv); err != nil {
		return err
	}
	for _, event := range esv.Events {
		if err := h.eventBus.Dispatch(ctx, event.AppendMetadata("internalized", "true")); err != nil {
			return err
		}
	}
	return nil
}

var _ eventbus.EventStreamHandler[orderdomain.OrderID, orderdomain.OrderEvent] = (*InternalizerEventStreamHandler)(nil)
