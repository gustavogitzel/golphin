package projection

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin"
)

// --- test types ---

type testID string

func (id testID) String() string { return string(id) }

type testEvent struct{ aggregateID testID }

func (e testEvent) AggregateID() golphin.AggregateID { return e.aggregateID }
func (e testEvent) EventID() golphin.EventID         { return golphin.EventID("evt") }
func (e testEvent) OccurredOn() time.Time            { return time.Time{} }
func (e testEvent) Metadata() map[string]string      { return nil }

// --- fake source ---

type sliceSource struct {
	records []EventRecord
	head    int64
}

func (s *sliceSource) ReadAfter(_ context.Context, after int64, limit int) ([]EventRecord, error) {
	var out []EventRecord
	for _, r := range s.records {
		if r.GlobalID > after {
			out = append(out, r)
			if len(out) == limit {
				break
			}
		}
	}
	return out, nil
}

func (s *sliceSource) Head(context.Context) (int64, error) { return s.head, nil }

// --- spy projection ---

type spyProjection struct {
	mu      sync.Mutex
	applied []golphin.EventStreamVersion[testID, testEvent]
	err     error
}

func (p *spyProjection) Apply(_ context.Context, esv golphin.EventStreamVersion[testID, testEvent]) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.err != nil {
		return p.err
	}
	p.applied = append(p.applied, esv)
	return nil
}

func (p *spyProjection) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.applied)
}

func (p *spyProjection) versions() []golphin.Version {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]golphin.Version, len(p.applied))
	for i, esv := range p.applied {
		out[i] = esv.Version
	}
	return out
}

// failingOnVersion returns an error when the stream version equals the given
// version (to exercise the partial-apply path).
type failingOnVersion struct {
	spyProjection
	failVersion golphin.Version
}

func (p *failingOnVersion) Apply(ctx context.Context, esv golphin.EventStreamVersion[testID, testEvent]) error {
	if esv.Version == p.failVersion {
		return errors.New("apply failed")
	}
	return p.spyProjection.Apply(ctx, esv)
}

// --- helpers ---

// memCheckpoints is a minimal in-memory CheckpointStore for the white-box tests
// (the projection/inmemory package would create an import cycle from here).
type memCheckpoints struct {
	mu sync.Mutex
	m  map[SubscriptionName]Checkpoint
}

func newMemCheckpoints() *memCheckpoints {
	return &memCheckpoints{m: make(map[SubscriptionName]Checkpoint)}
}

func (s *memCheckpoints) Get(_ context.Context, name SubscriptionName) (Checkpoint, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.m[name], nil
}

func (s *memCheckpoints) Set(_ context.Context, name SubscriptionName, cp Checkpoint) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.m[name] = cp
	return nil
}

func rec(id int64, aggID string, version int64) EventRecord {
	return EventRecord{
		GlobalID:     id,
		AggregateKey: golphin.AggregateKey{AggregateType: "order", AggregateID: aggID},
		Version:      golphin.Version(version),
	}
}

func decode(_ context.Context, r EventRecord) (golphin.EventStreamVersion[testID, testEvent], error) {
	return golphin.EventStreamVersion[testID, testEvent]{
		AggregateID: testID(r.AggregateKey.AggregateID),
		Version:     r.Version,
		Events:      []testEvent{{aggregateID: testID(r.AggregateKey.AggregateID)}},
	}, nil
}

func newTestManager(t *testing.T, source Source, decodeFn func(context.Context, EventRecord) (golphin.EventStreamVersion[testID, testEvent], error)) *Manager[testID, testEvent] {
	t.Helper()
	m, err := NewManager(Config[testID, testEvent]{
		Source:      source,
		Checkpoints: newMemCheckpoints(),
		Decode:      decodeFn,
		BatchSize:   100,
	})
	if err != nil {
		t.Fatalf("NewManager() error = %v", err)
	}
	return m
}

// --- tests ---

func TestRunAppliesInOrderAndAdvancesCheckpoint(t *testing.T) {
	m := newTestManager(t, &sliceSource{records: []EventRecord{
		rec(1, "a", 1), rec(2, "a", 2), rec(3, "b", 1),
	}}, decode)

	spy := &spyProjection{}
	name := SubscriptionName("order-summary")

	n, err := m.run(context.Background(), name, spy)
	if err != nil {
		t.Fatalf("run() error = %v", err)
	}
	if n != 3 {
		t.Fatalf("run() n = %d, want 3", n)
	}

	got := spy.versions()
	want := []golphin.Version{1, 2, 1}
	if len(got) != len(want) {
		t.Fatalf("applied versions = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("applied versions = %v, want %v (mismatch at %d)", got, want, i)
		}
	}

	cp, err := m.checkpoints.Get(context.Background(), name)
	if err != nil {
		t.Fatalf("checkpoint Get() error = %v", err)
	}
	if cp.LastGlobalID != 3 {
		t.Fatalf("checkpoint LastGlobalID = %d, want 3", cp.LastGlobalID)
	}
}

func TestRunEmptySourceReturnsZero(t *testing.T) {
	m := newTestManager(t, &sliceSource{}, decode)
	spy := &spyProjection{}

	n, err := m.run(context.Background(), "s", spy)
	if err != nil {
		t.Fatalf("run() error = %v", err)
	}
	if n != 0 {
		t.Fatalf("run() n = %d, want 0", n)
	}
	if spy.count() != 0 {
		t.Fatalf("applied = %d, want 0", spy.count())
	}
}

func TestRunResumesFromCheckpoint(t *testing.T) {
	m := newTestManager(t, &sliceSource{records: []EventRecord{
		rec(1, "a", 1), rec(2, "a", 2), rec(3, "a", 3),
	}}, decode)

	// Pre-seed the checkpoint so the run resumes after id 2.
	name := SubscriptionName("s")
	if err := m.checkpoints.Set(context.Background(), name, Checkpoint{LastGlobalID: 2}); err != nil {
		t.Fatalf("checkpoint Set() error = %v", err)
	}

	spy := &spyProjection{}
	n, err := m.run(context.Background(), name, spy)
	if err != nil {
		t.Fatalf("run() error = %v", err)
	}
	if n != 1 {
		t.Fatalf("run() n = %d, want 1 (only record 3 past checkpoint 2)", n)
	}
	if got := spy.versions(); len(got) != 1 || got[0] != 3 {
		t.Fatalf("applied versions = %v, want [3]", got)
	}
}

func TestRunDecodeErrorStopsBatch(t *testing.T) {
	wantErr := errors.New("decode failed")
	m := newTestManager(t, &sliceSource{records: []EventRecord{rec(1, "a", 1), rec(2, "a", 2)}},
		func(context.Context, EventRecord) (golphin.EventStreamVersion[testID, testEvent], error) {
			return golphin.EventStreamVersion[testID, testEvent]{}, wantErr
		})

	spy := &spyProjection{}
	n, err := m.run(context.Background(), "s", spy)
	if !errors.Is(err, wantErr) {
		t.Fatalf("run() error = %v, want %v", err, wantErr)
	}
	if n != 0 {
		t.Fatalf("run() n = %d, want 0", n)
	}
	if spy.count() != 0 {
		t.Fatalf("applied = %d, want 0", spy.count())
	}
}

func TestRunApplyErrorReturnsPartialAndKeepsCheckpoint(t *testing.T) {
	m := newTestManager(t, &sliceSource{records: []EventRecord{
		rec(1, "a", 1), rec(2, "a", 2), rec(3, "a", 3),
	}}, decode)

	spy := &failingOnVersion{failVersion: 2}
	name := SubscriptionName("s")

	n, err := m.run(context.Background(), name, spy)
	if err == nil {
		t.Fatal("run() error = nil, want apply error")
	}
	if n != 1 {
		t.Fatalf("run() n = %d, want 1 (record 1 applied, record 2 failed)", n)
	}

	// The checkpoint must have advanced only for record 1 (committed), never past
	// the failing record 2.
	cp, cerr := m.checkpoints.Get(context.Background(), name)
	if cerr != nil {
		t.Fatalf("checkpoint Get() error = %v", cerr)
	}
	if cp.LastGlobalID != 1 {
		t.Fatalf("checkpoint LastGlobalID = %d, want 1", cp.LastGlobalID)
	}
}

func TestStartStopLifecycle(t *testing.T) {
	m := newTestManager(t, &sliceSource{records: []EventRecord{
		rec(1, "a", 1), rec(2, "a", 2), rec(3, "a", 3),
	}}, decode)
	// Fast poll so the loop drains quickly.
	m.pollInterval = time.Millisecond

	spy := &spyProjection{}
	m.Register("order-summary", spy, nil)

	ctx, cancel := context.WithCancel(context.Background())
	if err := m.Start(ctx); err != nil {
		t.Fatalf("Start() error = %v", err)
	}

	waitFor(t, 2*time.Second, func() bool { return spy.count() == 3 })

	if err := m.Stop(context.Background()); err != nil {
		t.Fatalf("Stop() error = %v", err)
	}
	cancel()

	cp, err := m.checkpoints.Get(context.Background(), "order-summary")
	if err != nil {
		t.Fatalf("checkpoint Get() error = %v", err)
	}
	if cp.LastGlobalID != 3 {
		t.Fatalf("checkpoint LastGlobalID = %d, want 3", cp.LastGlobalID)
	}
}

func TestStartTwiceReturnsErrAlreadyStarted(t *testing.T) {
	m := newTestManager(t, &sliceSource{}, decode)
	m.Register("s", &spyProjection{}, nil)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := m.Start(ctx); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	defer func() { _ = m.Stop(context.Background()) }()

	if err := m.Start(ctx); !errors.Is(err, ErrAlreadyStarted) {
		t.Fatalf("second Start() error = %v, want %v", err, ErrAlreadyStarted)
	}
}

func TestStopBeforeStartReturnsErrNotStarted(t *testing.T) {
	m := newTestManager(t, &sliceSource{}, decode)
	if err := m.Stop(context.Background()); !errors.Is(err, ErrNotStarted) {
		t.Fatalf("Stop() error = %v, want %v", err, ErrNotStarted)
	}
}

func TestNewManagerValidatesDependencies(t *testing.T) {
	if _, err := NewManager(Config[testID, testEvent]{Checkpoints: newMemCheckpoints(), Decode: decode}); !errors.Is(err, ErrSourceRequired) {
		t.Fatalf("NewManager() error = %v, want %v", err, ErrSourceRequired)
	}
	if _, err := NewManager(Config[testID, testEvent]{Source: &sliceSource{}, Decode: decode}); !errors.Is(err, ErrCheckpointsRequired) {
		t.Fatalf("NewManager() error = %v, want %v", err, ErrCheckpointsRequired)
	}
	if _, err := NewManager(Config[testID, testEvent]{Source: &sliceSource{}, Checkpoints: newMemCheckpoints()}); !errors.Is(err, ErrDecodeRequired) {
		t.Fatalf("NewManager() error = %v, want %v", err, ErrDecodeRequired)
	}
}

func waitFor(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal("condition not met before timeout")
}
