package eventstore

import (
	"context"

	"github.com/gustavogitzel/golphin"
)

// DeserializeStreamVersion deserializes a raw stream version back into events.
// It is the public counterpart of the internal deserialize used by Load*,
// exposed so the relay can re-hydrate outbox entries before dispatching them to
// the event stream bus.
func DeserializeStreamVersion[E golphin.Event](ctx context.Context, s *EventStore, raw RawEventStreamVersion) ([]E, error) {
	return deserialize[E](ctx, s, raw)
}
