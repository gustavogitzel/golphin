// Package inmemory provides an in-memory relay.Store for tests and single-node
// development. Atomicity is trivially a mutex: the read-handle-delete cycle runs
// under one critical section, so there is no concurrency gap to coordinate.
package inmemory

import (
	"context"
	"sync"

	"github.com/gustavogitzel/golphin/relay"
)

// Store is an in-memory outbox implementing relay.Store. Entries are processed
// FIFO (the order they were appended in).
type Store struct {
	mu      sync.Mutex
	entries []relay.OutboxEntry
	nextID  int64
}

// NewStore returns an empty store assigning monotonic ids starting at 1.
func NewStore() *Store {
	return &Store{nextID: 1}
}

// Append adds entries to the outbox, assigning monotonic ids. It is used to seed
// tests and by an in-memory outbox middleware.
func (s *Store) Append(entries ...relay.OutboxEntry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range entries {
		entries[i].ID = s.nextID
		s.nextID++
		s.entries = append(s.entries, entries[i])
	}
}

// Len returns the number of pending entries.
func (s *Store) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.entries)
}

// Stats reports the pending entry count and the highest outbox id.
func (s *Store) Stats(_ context.Context) (relay.Stats, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var lag int64
	if n := len(s.entries); n > 0 {
		lag = s.entries[n-1].ID
	}
	return relay.Stats{Size: int64(len(s.entries)), Lag: lag}, nil
}

// ReadBatch implements relay.Store. It runs the whole read-handle-delete cycle
// under one lock, so handle must not re-enter the store (that would deadlock).
// On handler error the entries stay and are retried next cycle.
func (s *Store) ReadBatch(
	ctx context.Context,
	batchSize int,
	handle func(context.Context, []relay.OutboxEntry) error,
) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if len(s.entries) == 0 {
		return 0, nil
	}
	if batchSize <= 0 {
		batchSize = 100
	}

	n := batchSize
	if n > len(s.entries) {
		n = len(s.entries)
	}
	batch := make([]relay.OutboxEntry, n)
	copy(batch, s.entries[:n])

	if err := handle(ctx, batch); err != nil {
		return 0, err
	}

	s.entries = append([]relay.OutboxEntry(nil), s.entries[n:]...)
	return n, nil
}
