// Package inmemory provides an in-memory projection.CheckpointStore for tests
// and single-node development. Atomicity is a mutex: Get/Set are serialized, so
// there is no concurrency gap.
package inmemory

import (
	"context"
	"sync"

	"github.com/gustavogitzel/golphin/projection"
)

// CheckpointStore is an in-memory checkpoint store implementing
// projection.CheckpointStore.
type CheckpointStore struct {
	mu sync.Mutex
	m  map[projection.SubscriptionName]projection.Checkpoint
}

// NewCheckpointStore returns an empty store.
func NewCheckpointStore() *CheckpointStore {
	return &CheckpointStore{m: make(map[projection.SubscriptionName]projection.Checkpoint)}
}

// Get implements projection.CheckpointStore. It returns the zero-value
// Checkpoint for an unknown subscription (not an error).
func (s *CheckpointStore) Get(_ context.Context, name projection.SubscriptionName) (projection.Checkpoint, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.m[name], nil
}

// Set implements projection.CheckpointStore.
func (s *CheckpointStore) Set(_ context.Context, name projection.SubscriptionName, cp projection.Checkpoint) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.m[name] = cp
	return nil
}
