package projection

import "context"

// ExecuteFunc is the execution of one poll cycle of a subscription (read a batch
// from the source, fold each record into the projection, advance the checkpoint)
// in the shape middlewares wrap. It returns how many events were applied.
type ExecuteFunc func(ctx context.Context) (int, error)

// Middleware wraps one poll cycle. It is the extension point for logging,
// metrics and tracing around the batch cycle, mirroring relay.WorkerMiddleware.
// The first registered middleware is the outermost.
type Middleware func(next ExecuteFunc) ExecuteFunc

// MiddlewareFactory builds a name-bound Middleware for a subscription. It exists
// because — unlike the relay, which has a single outbox — a projection manager
// hosts N subscriptions, each with its own name and checkpoint, so observability
// middlewares need the subscription name to label metrics and logs.
type MiddlewareFactory func(name SubscriptionName) Middleware
