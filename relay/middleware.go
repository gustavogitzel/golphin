package relay

import "context"

// WorkerExecuteFunc is the execution of one batch (read + handle + delete) in
// the shape middlewares wrap.
type WorkerExecuteFunc func(ctx context.Context) (int, error)

// WorkerMiddleware wraps the execution of one batch (not the whole loop). It is
// the extension point for logging, metrics and tracing around the batch cycle.
// The first registered middleware is the outermost.
type WorkerMiddleware func(next WorkerExecuteFunc) WorkerExecuteFunc
