package eventbus

import (
	"context"

	"github.com/gustavogitzel/golphin"
)

// EventStreamHandler handles an EventStreamVersion — a batch of events belonging
// to the same aggregate and version.
type EventStreamHandler[ID golphin.AggregateID, E golphin.Event] interface {
	Handle(ctx context.Context, eventStreamVersion golphin.EventStreamVersion[ID, E]) error
}
