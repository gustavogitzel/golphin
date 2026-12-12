// Package projection is the read-model projection framework: a subscription
// consumes the global ordered event store and folds each stream version into a
// read model (relational table, in-memory view, search index, ...), checkpointing
// its progress so it can catch up, restart, or replay from zero.
package projection

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/backoff"
	"github.com/gustavogitzel/golphin/storage"
)

// Manager lifecycle errors.
var (
	ErrAlreadyStarted = errors.New("projection: already started")
	ErrNotStarted     = errors.New("projection: not started")
)

// Config validation errors.
var (
	ErrSourceRequired      = errors.New("projection: source is required")
	ErrCheckpointsRequired = errors.New("projection: checkpoints is required")
	ErrDecodeRequired      = errors.New("projection: decode is required")
)

// Config configures the projection manager.
type Config[ID golphin.AggregateID, E golphin.Event] struct {
	// Source reads the global ordered event store (raw records).
	Source Source
	// Checkpoints persists each subscription's cursor.
	Checkpoints CheckpointStore
	// Decode turns a raw record into a typed stream version (deserialize +
	// rebuild the aggregate id). Build one with EventStoreDecoder.
	Decode func(context.Context, EventRecord) (golphin.EventStreamVersion[ID, E], error)
	// Tx, when non-nil, wraps each apply+checkpoint in a transaction so the read
	// model write and the checkpoint advance commit atomically (Postgres).
	Tx storage.TxBeginner
	// BatchSize is the max records per poll. Defaults to 100.
	BatchSize int
	// PollInterval waits after an empty batch (the live tail). Defaults to 1s.
	PollInterval time.Duration
	// ErrorBackoff waits after a failed batch (apply error), growing with the
	// attempt. Defaults to Fibonacci(500ms, 30s).
	ErrorBackoff backoff.Backoff
	// Middlewares wrap each subscription's poll cycle (observability).
	Middlewares []MiddlewareFactory
}

// subscription is one registered projection plus its wrapped execution.
type subscription[ID golphin.AggregateID, E golphin.Event] struct {
	name       SubscriptionName
	projection Projection[ID, E]
	resetFn    func(context.Context) error // optional, used by Replay (T4)
	exec       ExecuteFunc
}

// Manager owns N projection subscriptions and their lifecycle: each subscription
// runs its own goroutine polling the source, applying events in order and
// advancing its checkpoint atomically with the read-model write.
type Manager[ID golphin.AggregateID, E golphin.Event] struct {
	source       Source
	checkpoints  CheckpointStore
	decode       func(context.Context, EventRecord) (golphin.EventStreamVersion[ID, E], error)
	tx           storage.TxBeginner
	head         HeadProvider // optional (nil when the source has no Head)
	batchSize    int
	pollInterval time.Duration
	errorBackoff backoff.Backoff
	middlewares  []MiddlewareFactory

	mu      sync.Mutex
	subs    map[SubscriptionName]*subscription[ID, E]
	cancel  context.CancelFunc
	wg      sync.WaitGroup
	started bool
}

// NewManager builds a validated manager, applying defaults for the optional
// tuning knobs.
func NewManager[ID golphin.AggregateID, E golphin.Event](cfg Config[ID, E]) (*Manager[ID, E], error) {
	if cfg.Source == nil {
		return nil, ErrSourceRequired
	}
	if cfg.Checkpoints == nil {
		return nil, ErrCheckpointsRequired
	}
	if cfg.Decode == nil {
		return nil, ErrDecodeRequired
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 100
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = time.Second
	}
	if cfg.ErrorBackoff == nil {
		cfg.ErrorBackoff = backoff.Fibonacci(500*time.Millisecond, 30*time.Second)
	}
	head, _ := cfg.Source.(HeadProvider)
	return &Manager[ID, E]{
		source:       cfg.Source,
		checkpoints:  cfg.Checkpoints,
		decode:       cfg.Decode,
		tx:           cfg.Tx,
		head:         head,
		batchSize:    cfg.BatchSize,
		pollInterval: cfg.PollInterval,
		errorBackoff: cfg.ErrorBackoff,
		middlewares:  cfg.Middlewares,
		subs:         make(map[SubscriptionName]*subscription[ID, E]),
	}, nil
}

// Register adds a projection under a subscription name, wrapping its poll cycle
// with the configured middlewares. resetFn is optional and consumed by Replay.
//
// Register must be called before Start: subscriptions registered after Start do
// not get a goroutine.
func (m *Manager[ID, E]) Register(name SubscriptionName, p Projection[ID, E], resetFn func(context.Context) error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	base := ExecuteFunc(func(ctx context.Context) (int, error) {
		return m.run(ctx, name, p)
	})
	exec := base
	for i := len(m.middlewares) - 1; i >= 0; i-- {
		exec = m.middlewares[i](name)(exec)
	}
	m.subs[name] = &subscription[ID, E]{name: name, projection: p, resetFn: resetFn, exec: exec}
}

// Start launches one goroutine per registered subscription and returns. It does
// not block.
func (m *Manager[ID, E]) Start(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.started {
		return ErrAlreadyStarted
	}

	ctx, cancel := context.WithCancel(ctx)
	m.cancel = cancel
	for _, sub := range m.subs {
		m.wg.Add(1)
		go func(sub *subscription[ID, E]) {
			defer m.wg.Done()
			m.runSubscription(ctx, sub)
		}(sub)
	}
	m.started = true
	return nil
}

// Stop cancels the subscriptions and waits for their goroutines to drain. It
// returns ctx.Err() if the caller's context is cancelled before the drain.
func (m *Manager[ID, E]) Stop(ctx context.Context) error {
	m.mu.Lock()
	if !m.started {
		m.mu.Unlock()
		return ErrNotStarted
	}
	m.cancel()
	m.mu.Unlock()

	done := make(chan struct{})
	go func() {
		m.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// run is one poll cycle: read the next batch past the checkpoint, fold each
// record into the projection and advance the checkpoint. It returns how many
// events were applied.
func (m *Manager[ID, E]) run(ctx context.Context, name SubscriptionName, p Projection[ID, E]) (int, error) {
	cp, err := m.checkpoints.Get(ctx, name)
	if err != nil {
		return 0, err
	}
	records, err := m.source.ReadAfter(ctx, cp.LastGlobalID, m.batchSize)
	if err != nil {
		return 0, err
	}

	applied := 0
	for _, rec := range records {
		esv, err := m.decode(ctx, rec)
		if err != nil {
			return applied, err
		}
		if err := m.applyAndCheckpoint(ctx, name, p, esv, rec.GlobalID); err != nil {
			return applied, err
		}
		applied++
	}
	return applied, nil
}

// applyAndCheckpoint folds one stream version into the projection and advances
// the checkpoint atomically (same transaction on Postgres via storage.InTx;
// otherwise a plain sequence on backends without transactions).
func (m *Manager[ID, E]) applyAndCheckpoint(
	ctx context.Context,
	name SubscriptionName,
	p Projection[ID, E],
	esv golphin.EventStreamVersion[ID, E],
	globalID int64,
) error {
	apply := func(ctx context.Context) error {
		if err := p.Apply(ctx, esv); err != nil {
			return err
		}
		return m.checkpoints.Set(ctx, name, Checkpoint{LastGlobalID: globalID, UpdatedAt: time.Now().UTC()})
	}
	if m.tx != nil {
		return storage.InTx(ctx, m.tx, apply)
	}
	return apply(ctx)
}

// runSubscription drives the poll loop until ctx is cancelled. An empty batch
// waits the poll interval; a failed batch backs off and retries; a non-empty
// batch loops immediately (catch-up == live, just a different distance from the
// head).
func (m *Manager[ID, E]) runSubscription(ctx context.Context, sub *subscription[ID, E]) {
	var errorCount int64
	for {
		if err := ctx.Err(); err != nil {
			return
		}

		n, err := sub.exec(ctx)
		if err != nil {
			errorCount++
			if waitErr := m.errorBackoff.Delay(ctx, errorCount); waitErr != nil {
				return
			}
			continue
		}

		errorCount = 0
		if n == 0 {
			if waitErr := backoff.Fixed(m.pollInterval).Delay(ctx, 1); waitErr != nil {
				return
			}
		}
	}
}
