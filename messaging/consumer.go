package messaging

import (
	"context"
	"fmt"
	"sync"

	"golang.org/x/sync/errgroup"
)

// Lifecycle is a startable/stoppable component.
type Lifecycle interface {
	Start(ctx context.Context) error
	Stop(ctx context.Context) error
}

// MessageConsumerHandler handles a consumed message.
type MessageConsumerHandler interface {
	Handle(ctx context.Context, msg Message) error
}

// MessageConsumer consumes messages from one or more subscribers.
type MessageConsumer interface {
	Lifecycle
	Subscribers() []MessageSubscriber
}

// NewConsumer builds a MessageConsumer from subscribers. It fails if two
// subscribers share the same endpoint.
func NewConsumer(subscribers ...MessageSubscriber) (MessageConsumer, error) {
	seen := make(map[Endpoint]int, len(subscribers))
	for _, s := range subscribers {
		seen[s.Endpoint()]++
	}
	for endpoint, count := range seen {
		if count > 1 {
			return nil, fmt.Errorf(
				"you cannot define more than 1 subscriber for the same endpoint %s, consider increasing the number of workers instead",
				endpoint,
			)
		}
	}
	return &consumer{subscribers: subscribers}, nil
}

type consumer struct {
	subscribers []MessageSubscriber

	mu      sync.Mutex
	running []*runningWorker
}

func (c *consumer) Subscribers() []MessageSubscriber { return c.subscribers }

func (c *consumer) Start(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if len(c.running) > 0 {
		return nil // idempotent
	}

	closed := createWorkers(c.subscribers)
	opened, err := openAll(ctx, closed)
	if err != nil {
		return err
	}
	running, err := startAll(ctx, opened)
	if err != nil {
		return err
	}
	c.running = running
	return nil
}

func (c *consumer) Stop(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if len(c.running) == 0 {
		return nil
	}
	defer func() { c.running = nil }()
	return stopAndCloseAll(ctx, c.running)
}

func createWorkers(subscribers []MessageSubscriber) []*closedWorker {
	var workers []*closedWorker
	for _, s := range subscribers {
		for i := 1; i <= s.Workers(); i++ {
			workers = append(workers, &closedWorker{
				id:         WorkerID(fmt.Sprintf("%s-worker-%d", s.ID(), i)),
				subscriber: s,
			})
		}
	}
	return workers
}

func openAll(ctx context.Context, workers []*closedWorker) ([]*openWorker, error) {
	opened := make([]*openWorker, len(workers))
	var g errgroup.Group
	for i, w := range workers {
		i, w := i, w
		g.Go(func() error {
			ow, err := w.open(ctx)
			if err != nil {
				return err
			}
			opened[i] = ow
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		for _, ow := range opened {
			if ow != nil {
				_ = ow.close(ctx)
			}
		}
		return nil, err
	}
	return opened, nil
}

func startAll(ctx context.Context, workers []*openWorker) ([]*runningWorker, error) {
	running := make([]*runningWorker, len(workers))
	var g errgroup.Group
	for i, w := range workers {
		i, w := i, w
		g.Go(func() error {
			rw, err := w.start(ctx)
			if err != nil {
				return err
			}
			running[i] = rw
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		for _, rw := range running {
			if rw != nil {
				_ = rw.stopAndClose(ctx)
			}
		}
		return nil, err
	}
	return running, nil
}

func stopAndCloseAll(ctx context.Context, workers []*runningWorker) error {
	var g errgroup.Group
	for _, w := range workers {
		w := w
		g.Go(func() error {
			return w.stopAndClose(ctx)
		})
	}
	return g.Wait()
}
