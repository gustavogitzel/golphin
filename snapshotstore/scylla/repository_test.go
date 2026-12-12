package scylla

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/gocql/gocql"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/snapshotstore"
)

const tableName = "snapshots"

var testTime = time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)

func testSnapshotID() golphin.AggregateKey {
	return golphin.AggregateKey{AggregateType: "test", AggregateID: "agg-1"}
}

func testSnapshot(version int64) snapshotstore.RawAggregateSnapshot {
	return snapshotstore.RawAggregateSnapshot{
		SnapshotID: testSnapshotID(),
		Version:    golphin.Version(version),
		Schema:     "avro:test:1",
		Data:       []byte(fmt.Sprintf("data-%d", version)),
		TakenOn:    testTime,
	}
}

func newRepo() *Repository {
	return &Repository{db: newFakeSession(), tableName: tableName}
}

// fakeSession is an in-memory gocql seam: table -> id -> version -> snapshot.
type fakeSession struct {
	rows map[string]map[string]map[int64]snapshotstore.RawAggregateSnapshot
}

func newFakeSession() *fakeSession {
	return &fakeSession{rows: map[string]map[string]map[int64]snapshotstore.RawAggregateSnapshot{}}
}

func (f *fakeSession) Query(stmt string, values ...interface{}) Query {
	return &fakeQuery{s: f, stmt: stmt, values: values}
}

func (f *fakeSession) put(table string, s snapshotstore.RawAggregateSnapshot) {
	id := s.SnapshotID.String()
	if f.rows[table] == nil {
		f.rows[table] = map[string]map[int64]snapshotstore.RawAggregateSnapshot{}
	}
	if f.rows[table][id] == nil {
		f.rows[table][id] = map[int64]snapshotstore.RawAggregateSnapshot{}
	}
	f.rows[table][id][s.Version.ToInt64()] = s
}

func (f *fakeSession) exists(table, id string, version int64) bool {
	m, ok := f.rows[table][id]
	if !ok {
		return false
	}
	_, ok = m[version]
	return ok
}

func (f *fakeSession) delete(table, id string, version int64) {
	delete(f.rows[table][id], version)
}

func (f *fakeSession) deleteAll(table, id string) {
	delete(f.rows[table], id)
}

func (f *fakeSession) snapshots(table, id string) []snapshotstore.RawAggregateSnapshot {
	m := f.rows[table][id]
	out := make([]snapshotstore.RawAggregateSnapshot, 0, len(m))
	for _, s := range m {
		out = append(out, s)
	}
	return out
}

type fakeQuery struct {
	s      *fakeSession
	stmt   string
	values []interface{}
	ctx    context.Context
}

func (q *fakeQuery) WithContext(ctx context.Context) Query {
	q.ctx = ctx
	return q
}

func (q *fakeQuery) MapScanCAS(dest map[string]interface{}) (bool, error) {
	table := intoTable(q.stmt)
	id := q.values[0].(string)
	version := q.values[1].(int64)
	if q.s.exists(table, id, version) {
		dest["[applied]"] = false
		return false, nil
	}
	q.s.put(table, snapshotstore.RawAggregateSnapshot{
		SnapshotID: mustKey(id),
		Version:    golphin.Version(version),
		Schema:     q.values[2].(string),
		Data:       q.values[3].([]byte),
		TakenOn:    q.values[4].(time.Time),
	})
	dest["[applied]"] = true
	return true, nil
}

func (q *fakeQuery) Scan(dest ...interface{}) error {
	table := fromTable(q.stmt)
	id := q.values[0].(string)

	if strings.Contains(q.stmt, "max(") {
		var max int64
		for _, s := range q.s.snapshots(table, id) {
			if v := s.Version.ToInt64(); v > max {
				max = v
			}
		}
		*(dest[0].(*int64)) = max
		return nil
	}

	snap, ok := q.latestMatching(table, id)
	if !ok {
		return gocql.ErrNotFound
	}
	assignRow(dest, []interface{}{
		snap.SnapshotID.String(),
		snap.Version.ToInt64(),
		snap.Schema,
		snap.Data,
		snap.TakenOn,
	})
	return nil
}

func (q *fakeQuery) latestMatching(table, id string) (snapshotstore.RawAggregateSnapshot, bool) {
	var op string
	var th int64
	var hasFilter bool
	switch {
	case strings.Contains(q.stmt, "version = "):
		op, th, hasFilter = "=", q.values[1].(int64), true
	case strings.Contains(q.stmt, "version > "):
		op, th, hasFilter = ">", q.values[1].(int64), true
	case strings.Contains(q.stmt, "version <= "):
		op, th, hasFilter = "<=", q.values[1].(int64), true
	}

	var best snapshotstore.RawAggregateSnapshot
	found := false
	for _, s := range q.s.snapshots(table, id) {
		v := s.Version.ToInt64()
		if hasFilter {
			switch op {
			case "=":
				if v != th {
					continue
				}
			case ">":
				if v <= th {
					continue
				}
			case "<=":
				if v > th {
					continue
				}
			}
		}
		if !found || v > best.Version.ToInt64() {
			best, found = s, true
		}
	}
	return best, found
}

func (q *fakeQuery) Exec() error {
	table := fromTable(q.stmt)
	id := q.values[0].(string)
	if strings.Contains(q.stmt, "AND version = ") {
		q.s.delete(table, id, q.values[1].(int64))
	} else {
		q.s.deleteAll(table, id)
	}
	return nil
}

func assignRow(dest []interface{}, row []interface{}) {
	for j, d := range dest {
		switch p := d.(type) {
		case *string:
			*p = row[j].(string)
		case *int64:
			*p = row[j].(int64)
		case *[]byte:
			*p = row[j].([]byte)
		case *time.Time:
			*p = row[j].(time.Time)
		}
	}
}

func mustKey(id string) golphin.AggregateKey {
	key, err := golphin.ParseAggregateKey(id)
	if err != nil {
		panic(err)
	}
	return key
}

func intoTable(stmt string) string {
	s := strings.TrimPrefix(stmt, "INSERT INTO ")
	if i := strings.IndexByte(s, '('); i >= 0 {
		s = s[:i]
	}
	return strings.TrimSpace(s)
}

func fromTable(stmt string) string {
	s := strings.Split(stmt, " FROM ")
	if len(s) < 2 {
		return ""
	}
	rest := s[1]
	if i := strings.Index(rest, " WHERE "); i >= 0 {
		rest = rest[:i]
	}
	return strings.TrimSpace(rest)
}

func TestPersistenceMode(t *testing.T) {
	repo := newRepo()
	if got := repo.PersistenceMode(); got != snapshotstore.AllVersions {
		t.Fatalf("PersistenceMode() = %v, want %v", got, snapshotstore.AllVersions)
	}
}

func TestSaveAndReadRoundTrip(t *testing.T) {
	repo := newRepo()
	ctx := context.Background()

	if err := repo.SaveSnapshot(ctx, testSnapshot(1)); err != nil {
		t.Fatalf("SaveSnapshot(1) error = %v", err)
	}
	if err := repo.SaveSnapshot(ctx, testSnapshot(2)); err != nil {
		t.Fatalf("SaveSnapshot(2) error = %v", err)
	}

	got, err := repo.ReadSnapshot(ctx, testSnapshotID(), 1)
	if err != nil {
		t.Fatalf("ReadSnapshot() error = %v", err)
	}
	if got == nil {
		t.Fatal("ReadSnapshot() = nil, want snapshot 1")
	}
	if got.Version != 1 || string(got.Data) != "data-1" || got.Schema != "avro:test:1" {
		t.Fatalf("ReadSnapshot() = %+v, want version 1, data data-1, schema avro:test:1", got)
	}
	if !got.TakenOn.Equal(testTime) {
		t.Fatalf("ReadSnapshot().TakenOn = %v, want %v", got.TakenOn, testTime)
	}

	latest, err := repo.ReadLatestSnapshot(ctx, testSnapshotID())
	if err != nil {
		t.Fatalf("ReadLatestSnapshot() error = %v", err)
	}
	if latest == nil || latest.Version != 2 {
		t.Fatalf("ReadLatestSnapshot() = %+v, want version 2", latest)
	}
}

func TestReadSnapshotAbsent(t *testing.T) {
	repo := newRepo()
	got, err := repo.ReadSnapshot(context.Background(), testSnapshotID(), 1)
	if err != nil {
		t.Fatalf("ReadSnapshot() error = %v", err)
	}
	if got != nil {
		t.Fatalf("ReadSnapshot() = %+v, want nil", got)
	}
}

func TestReadLatestSnapshotEmpty(t *testing.T) {
	repo := newRepo()
	got, err := repo.ReadLatestSnapshot(context.Background(), testSnapshotID())
	if err != nil {
		t.Fatalf("ReadLatestSnapshot() error = %v", err)
	}
	if got != nil {
		t.Fatalf("ReadLatestSnapshot() = %+v, want nil", got)
	}
}

func TestReadLatestSnapshotFilters(t *testing.T) {
	repo := newRepo()
	ctx := context.Background()
	for _, v := range []int64{1, 2, 3} {
		if err := repo.SaveSnapshot(ctx, testSnapshot(v)); err != nil {
			t.Fatalf("SaveSnapshot(%d) error = %v", v, err)
		}
	}

	after, err := repo.ReadLatestSnapshotAfterVersion(ctx, testSnapshotID(), 1)
	if err != nil {
		t.Fatalf("ReadLatestSnapshotAfterVersion() error = %v", err)
	}
	if after == nil || after.Version != 3 {
		t.Fatalf("ReadLatestSnapshotAfterVersion() = %+v, want version 3", after)
	}

	upTo, err := repo.ReadLatestSnapshotUpToVersion(ctx, testSnapshotID(), 2)
	if err != nil {
		t.Fatalf("ReadLatestSnapshotUpToVersion() error = %v", err)
	}
	if upTo == nil || upTo.Version != 2 {
		t.Fatalf("ReadLatestSnapshotUpToVersion() = %+v, want version 2", upTo)
	}
}

func TestReadLatestVersion(t *testing.T) {
	repo := newRepo()
	ctx := context.Background()

	got, err := repo.ReadLatestVersion(ctx, testSnapshotID())
	if err != nil {
		t.Fatalf("ReadLatestVersion() error = %v", err)
	}
	if got != golphin.MinVersion {
		t.Fatalf("ReadLatestVersion() = %d, want MinVersion (%d)", got, golphin.MinVersion)
	}

	for _, v := range []int64{1, 2, 3} {
		if err := repo.SaveSnapshot(ctx, testSnapshot(v)); err != nil {
			t.Fatalf("SaveSnapshot(%d) error = %v", v, err)
		}
	}

	got, err = repo.ReadLatestVersion(ctx, testSnapshotID())
	if err != nil {
		t.Fatalf("ReadLatestVersion() error = %v", err)
	}
	if got != 3 {
		t.Fatalf("ReadLatestVersion() = %d, want 3", got)
	}
}

func TestSaveDuplicateReturnsConcurrencyError(t *testing.T) {
	repo := newRepo()
	ctx := context.Background()

	if err := repo.SaveSnapshot(ctx, testSnapshot(1)); err != nil {
		t.Fatalf("SaveSnapshot(1) error = %v", err)
	}

	err := repo.SaveSnapshot(ctx, testSnapshot(1))
	var conc snapshotstore.SnapshotStoreOptimisticConcurrencyError
	if !errors.As(err, &conc) {
		t.Fatalf("expected SnapshotStoreOptimisticConcurrencyError, got %v", err)
	}
	if conc.CurrentVersion != 1 {
		t.Fatalf("CurrentVersion = %d, want 1", conc.CurrentVersion)
	}
}

func TestRemoveSnapshot(t *testing.T) {
	repo := newRepo()
	ctx := context.Background()

	if err := repo.SaveSnapshot(ctx, testSnapshot(1)); err != nil {
		t.Fatalf("SaveSnapshot(1) error = %v", err)
	}
	if err := repo.RemoveSnapshot(ctx, testSnapshotID(), 1); err != nil {
		t.Fatalf("RemoveSnapshot() error = %v", err)
	}

	got, err := repo.ReadSnapshot(ctx, testSnapshotID(), 1)
	if err != nil {
		t.Fatalf("ReadSnapshot() error = %v", err)
	}
	if got != nil {
		t.Fatalf("ReadSnapshot() = %+v, want nil", got)
	}
}

func TestRemoveSnapshots(t *testing.T) {
	repo := newRepo()
	ctx := context.Background()

	for _, v := range []int64{1, 2} {
		if err := repo.SaveSnapshot(ctx, testSnapshot(v)); err != nil {
			t.Fatalf("SaveSnapshot(%d) error = %v", v, err)
		}
	}
	if err := repo.RemoveSnapshots(ctx, testSnapshotID()); err != nil {
		t.Fatalf("RemoveSnapshots() error = %v", err)
	}

	got, err := repo.ReadLatestSnapshot(ctx, testSnapshotID())
	if err != nil {
		t.Fatalf("ReadLatestSnapshot() error = %v", err)
	}
	if got != nil {
		t.Fatalf("ReadLatestSnapshot() = %+v, want nil", got)
	}
}

func TestValidateSchema(t *testing.T) {
	repo := newRepo()
	if err := repo.ValidateSchema(context.Background()); err != nil {
		t.Fatalf("ValidateSchema() error = %v", err)
	}
}
