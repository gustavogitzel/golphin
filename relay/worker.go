package relay

import (
	"context"
	"errors"
	"time"

	"github.com/gustavogitzel/golphin/backoff"
)

// Worker errors.
var (
	ErrStoreRequired   = errors.New("relay: store is required")
	ErrHandlerRequired = errors.New("relay: handler is required")
)

// WorkerConfig configures a single relay worker.
type WorkerConfig struct {
	// Store and Handler are shared across workers; the backend coordinates
	// concurrent reads (SKIP LOCKED, lease, mutex).
	Store   Store
	Handler Handler
	// BatchSize is the max entries per batch. Defaults to 100; must be > 0.
	BatchSize int
	// DefaultDelay waits after a full batch (non-empty). Defaults to Fixed(50ms).
	DefaultDelay backoff.Backoff
	// EmptyDelay waits when the outbox is empty. Defaults to Fibonacci(100ms, 5s).
	EmptyDelay backoff.Backoff
	// ErrorDelay waits after a batch error. Defaults to Fibonacci(500ms, 30s).
	ErrorDelay backoff.Backoff
	// Middlewares wrap each batch execution.
	Middlewares []WorkerMiddleware
}

// Worker runs the read-handle-delete loop against a Store until ctx is done.
type Worker struct {
	cfg  WorkerConfig
	exec WorkerExecuteFunc
}

// NewWorker builds a validated Worker, applying the middlewares (first
// registered is outermost).
func NewWorker(cfg WorkerConfig) (*Worker, error) {
	if cfg.Store == nil {
		return nil, ErrStoreRequired
	}
	if cfg.Handler == nil {
		return nil, ErrHandlerRequired
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 100
	}
	if cfg.DefaultDelay == nil {
		cfg.DefaultDelay = backoff.Fixed(50 * time.Millisecond)
	}
	if cfg.EmptyDelay == nil {
		cfg.EmptyDelay = backoff.Fibonacci(100*time.Millisecond, 5*time.Second)
	}
	if cfg.ErrorDelay == nil {
		cfg.ErrorDelay = backoff.Fibonacci(500*time.Millisecond, 30*time.Second)
	}

	base := WorkerExecuteFunc(func(ctx context.Context) (int, error) {
		return cfg.Store.ReadBatch(ctx, cfg.BatchSize, cfg.Handler.Handle)
	})
	exec := base
	for i := len(cfg.Middlewares) - 1; i >= 0; i-- {
		exec = cfg.Middlewares[i](exec)
	}
	return &Worker{cfg: cfg, exec: exec}, nil
}

// Run loops until ctx is cancelled. It returns ctx.Err() on normal shutdown.
// Each batch error only affects this worker (backoff + retry); empty batches
// back off with a growing delay, full batches use a short fixed delay.
func (w *Worker) Run(ctx context.Context) error {
	var emptyCount, errorCount int64
	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		n, err := w.exec(ctx)
		if err != nil {
			errorCount++
			if waitErr := w.cfg.ErrorDelay.Delay(ctx, errorCount); waitErr != nil {
				return waitErr
			}
			continue
		}

		errorCount = 0
		if n == 0 {
			emptyCount++
			if waitErr := w.cfg.EmptyDelay.Delay(ctx, emptyCount); waitErr != nil {
				return waitErr
			}
			continue
		}

		emptyCount = 0
		if waitErr := w.cfg.DefaultDelay.Delay(ctx, 1); waitErr != nil {
			return waitErr
		}
	}
}
