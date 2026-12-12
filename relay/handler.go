package relay

import "context"

// Handler is the sink of the relay: it performs the side effect (publish to
// Kafka, write to a read model, ...) for a batch of outbox entries. It receives
// raw OutboxEntry values; deserializing into concrete event types is the
// handler's responsibility.
//
// At-least-once semantics means Handle must be idempotent: on a crash between
// publish and delete, the same entries are handed to Handle again.
type Handler interface {
	Handle(ctx context.Context, batch []OutboxEntry) error
}

// HandlerFunc adapts a function to Handler.
type HandlerFunc func(context.Context, []OutboxEntry) error

// Handle implements Handler.
func (f HandlerFunc) Handle(ctx context.Context, batch []OutboxEntry) error {
	return f(ctx, batch)
}
