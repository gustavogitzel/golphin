package postgres

import (
	"context"
	_ "embed"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/projection"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed manager_schema.sql
var managerSchemaSQL string

const (
	itEventTable    = "projection_test_event_stream"
	itCheckpointTbl = "projection_test_checkpoint"
)

// --- test types ---

type itID string

func (id itID) String() string { return string(id) }

type itEvent struct{}

func (itEvent) AggregateID() golphin.AggregateID { return itID("") }
func (itEvent) EventID() golphin.EventID         { return golphin.EventID("") }
func (itEvent) OccurredOn() time.Time            { return time.Time{} }
func (itEvent) Metadata() map[string]string      { return nil }

type countingProjection struct {
	mu      sync.Mutex
	applied []golphin.Version
}

func (p *countingProjection) Apply(_ context.Context, esv golphin.EventStreamVersion[itID, itEvent]) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.applied = append(p.applied, esv.Version)
	return nil
}

func (p *countingProjection) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.applied)
}

func itDecode(_ context.Context, r projection.EventRecord) (golphin.EventStreamVersion[itID, itEvent], error) {
	return golphin.EventStreamVersion[itID, itEvent]{
		AggregateID: itID(r.AggregateKey.AggregateID),
		Version:     r.Version,
		Events:      []itEvent{{}},
	}, nil
}

// --- db helper ---

func managerTestDB(t *testing.T) *pgxpool.Pool {
	if testing.Short() {
		t.Skip("skipping integration test in -short mode")
	}
	dsn := os.Getenv("GOLPHIN_TEST_POSTGRES_URL")
	if dsn == "" {
		dsn = "postgres://golphin:golphin@localhost:5432/golphin"
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Skipf("skipping integration test: cannot build pool: %v", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		t.Skipf("skipping integration test: postgres not reachable: %v", err)
	}
	if _, err := pool.Exec(ctx, managerSchemaSQL); err != nil {
		pool.Close()
		t.Fatalf("apply schema: %v", err)
	}
	for _, table := range []string{itEventTable, itCheckpointTbl} {
		if _, err := pool.Exec(ctx, "TRUNCATE "+table+" RESTART IDENTITY"); err != nil {
			pool.Close()
			t.Fatalf("truncate %s: %v", table, err)
		}
	}
	return pool
}

func insertEvent(ctx context.Context, t *testing.T, pool *pgxpool.Pool, streamID string, version int32) {
	t.Helper()
	_, err := pool.Exec(ctx,
		`INSERT INTO `+itEventTable+` (stream_id, version, data, "schema", first_event_occurred_on, last_event_occurred_on, total_events)
		 VALUES ($1, $2, $3, $4, now(), now(), 1)`,
		streamID, version, []byte("data"), "avro:order:1",
	)
	if err != nil {
		t.Fatalf("insert event: %v", err)
	}
}

// --- tests ---

func TestSourceXminGuardDoesNotSkipUncommittedLowerID(t *testing.T) {
	pool := managerTestDB(t)
	defer pool.Close()
	ctx := context.Background()

	src := NewSource(pool, itEventTable)

	// TX1 reserves id 1 but does not commit.
	tx1, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx1.Rollback(ctx) }()
	if _, err := tx1.Exec(ctx, `INSERT INTO `+itEventTable+` (stream_id, version, data, "schema", first_event_occurred_on, last_event_occurred_on, total_events) VALUES ($1,$2,$3,$4,now(),now(),1)`, "order:a", int32(1), []byte("data"), "avro:order:1"); err != nil {
		t.Fatal(err)
	}

	// TX2 reserves id 2 and commits first.
	insertEvent(ctx, t, pool, "order:b", 2)

	// While TX1 is in flight, the source must NOT return id 2 either: the xmin
	// filter blocks reading past an uncommitted lower id (BUG 1).
	records, err := src.ReadAfter(ctx, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 0 {
		t.Fatalf("ReadAfter() returned %d records while a lower id is uncommitted, want 0", len(records))
	}

	// Commit TX1: now both ids become visible, in order.
	if err := tx1.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	records, err = src.ReadAfter(ctx, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 2 {
		t.Fatalf("ReadAfter() records = %d, want 2", len(records))
	}
	if records[0].GlobalID != 1 || records[1].GlobalID != 2 {
		t.Fatalf("ReadAfter() order = [%d %d], want [1 2]", records[0].GlobalID, records[1].GlobalID)
	}
}

func TestManagerProcessesTwoSubscriptionsIndependently(t *testing.T) {
	pool := managerTestDB(t)
	defer pool.Close()
	ctx := context.Background()

	for i := int32(1); i <= 3; i++ {
		insertEvent(ctx, t, pool, "order:a", i)
	}

	src := NewSource(pool, itEventTable)
	checkpoints := NewStore(pool, itCheckpointTbl)

	manager, err := projection.NewManager(projection.Config[itID, itEvent]{
		Source:       src,
		Checkpoints:  checkpoints,
		Decode:       itDecode,
		Tx:           pool,
		BatchSize:    100,
		PollInterval: time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewManager() error = %v", err)
	}

	subA := &countingProjection{}
	subB := &countingProjection{}
	manager.Register("a", subA, nil)
	manager.Register("b", subB, nil)

	runCtx, cancel := context.WithCancel(ctx)
	if err := manager.Start(runCtx); err != nil {
		t.Fatalf("Start() error = %v", err)
	}

	// Wait until BOTH subscriptions' checkpoints reach the head (3). Waiting on
	// the checkpoint (not just the in-memory count) avoids the window where the
	// projection has applied the last event but its checkpoint commit is still in
	// flight.
	waitForInt(t, 3*time.Second, func() bool {
		cpA, err := checkpoints.Get(ctx, "a")
		if err != nil {
			return false
		}
		cpB, err := checkpoints.Get(ctx, "b")
		if err != nil {
			return false
		}
		return cpA.LastGlobalID == 3 && cpB.LastGlobalID == 3
	})

	if err := manager.Stop(ctx); err != nil {
		t.Fatalf("Stop() error = %v", err)
	}
	cancel()

	if subA.count() != 3 || subB.count() != 3 {
		t.Fatalf("applied counts = (%d, %d), want (3, 3)", subA.count(), subB.count())
	}

	// Both checkpoints must have advanced to the head (3), independently.
	for _, name := range []projection.SubscriptionName{"a", "b"} {
		cp, err := checkpoints.Get(ctx, name)
		if err != nil {
			t.Fatalf("checkpoint Get(%s) error = %v", name, err)
		}
		if cp.LastGlobalID != 3 {
			t.Fatalf("checkpoint %s LastGlobalID = %d, want 3", name, cp.LastGlobalID)
		}
	}
}

func waitForInt(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("condition not met before timeout")
}
