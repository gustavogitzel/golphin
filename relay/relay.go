package relay

import (
	"context"
	"errors"
	"sync"

	"github.com/gustavogitzel/golphin/backoff"
)

// Relay lifecycle errors.
var (
	ErrAlreadyStarted = errors.New("relay: already started")
	ErrNotStarted     = errors.New("relay: not started")
)

// Config configures the relay facade: N workers sharing a Store and a Handler.
type Config struct {
	// NumWorkers is the number of workers. Defaults to 1. All workers share the
	// Store + Handler; the backend coordinates concurrent reads.
	NumWorkers   int
	Store        Store
	Handler      Handler
	BatchSize    int
	DefaultDelay backoff.Backoff
	EmptyDelay   backoff.Backoff
	ErrorDelay   backoff.Backoff
	Middlewares  []WorkerMiddleware
}

// Relay owns a pool of workers and their lifecycle.
type Relay struct {
	workers []*Worker

	mu      sync.Mutex
	cancel  context.CancelFunc
	wg      sync.WaitGroup
	started bool
}

// New builds a Relay with cfg.NumWorkers workers (defaults to 1).
func New(cfg Config) (*Relay, error) {
	if cfg.NumWorkers <= 0 {
		cfg.NumWorkers = 1
	}
	workers := make([]*Worker, cfg.NumWorkers)
	for i := range workers {
		w, err := NewWorker(WorkerConfig{
			Store:        cfg.Store,
			Handler:      cfg.Handler,
			BatchSize:    cfg.BatchSize,
			DefaultDelay: cfg.DefaultDelay,
			EmptyDelay:   cfg.EmptyDelay,
			ErrorDelay:   cfg.ErrorDelay,
			Middlewares:  cfg.Middlewares,
		})
		if err != nil {
			return nil, err
		}
		workers[i] = w
	}
	return &Relay{workers: workers}, nil
}

// Start launches one goroutine per worker and returns. It does not block.
func (r *Relay) Start(parent context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.started {
		return ErrAlreadyStarted
	}

	ctx, cancel := context.WithCancel(parent)
	r.cancel = cancel
	for _, w := range r.workers {
		r.wg.Add(1)
		go func(w *Worker) {
			defer r.wg.Done()
			_ = w.Run(ctx)
		}(w)
	}
	r.started = true
	return nil
}

// Stop cancels the worker context and waits for all workers to finish. It
// returns ctx.Err() if the caller's context is cancelled before the workers
// drain.
func (r *Relay) Stop(ctx context.Context) error {
	r.mu.Lock()
	if !r.started {
		r.mu.Unlock()
		return ErrNotStarted
	}
	r.cancel()
	r.mu.Unlock()

	done := make(chan struct{})
	go func() {
		r.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
