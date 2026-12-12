package eventbus

import (
	"context"

	"github.com/gustavogitzel/golphin"
)

// EventStreamDispatcher dispatches a DispatchedEventStreamVersion.
type EventStreamDispatcher[ID golphin.AggregateID, E golphin.Event] interface {
	Dispatch(ctx context.Context, eventStreamVersion DispatchedEventStreamVersion[ID, E]) error
}
