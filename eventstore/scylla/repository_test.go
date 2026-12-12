package scylla

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventstore"
)

const tableName = "events"

var testTime = time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)

func testStreamID() golphin.AggregateKey {
	return golphin.AggregateKey{AggregateType: "test", AggregateID: "agg-1"}
}

func testRaw(version int64) eventstore.RawEventStreamVersion {
	return eventstore.RawEventStreamVersion{
		StreamID:             testStreamID(),
		Version:              golphin.Version(version),
		Schema:               "avro:test:1",
		Data:                 []byte(fmt.Sprintf("data-%d", version)),
		TotalEvents:          1,
		FirstEventOccurredOn: testTime,
		LastEventOccurredOn:  testTime,
	}
}

func newRepo() *Repository {
	return &Repository{db: newFakeSession(), tableName: tableName}
}

// fakeSession is an in-memory gocql seam: table -> id -> version -> raw.
type fakeSession struct {
	rows map[string]map[string]map[int64]eventstore.RawEventStreamVersion
}

func newFakeSession() *fakeSession {
	return &fakeSession{rows: map[string]map[string]map[int64]eventstore.RawEventStreamVersion{}}
}

func (f *fakeSession) Query(stmt string, values ...interface{}) Query {
	return &fakeQuery{s: f, stmt: stmt, values: values}
}

func (f *fakeSession) put(table string, raw eventstore.RawEventStreamVersion) {
	id := raw.StreamID.String()
	if f.rows[table] == nil {
		f.rows[table] = map[string]map[int64]eventstore.RawEventStreamVersion{}
	}
	if f.rows[table][id] == nil {
		f.rows[table][id] = map[int64]eventstore.RawEventStreamVersion{}
	}
	f.rows[table][id][raw.Version.ToInt64()] = raw
}

func (f *fakeSession) exists(table, id string, version int64) bool {
	m, ok := f.rows[table][id]
	if !ok {
		return false
	}
	_, ok = m[version]
	return ok
}

func (f *fakeSession) versions(table, id string) []eventstore.RawEventStreamVersion {
	m := f.rows[table][id]
	out := make([]eventstore.RawEventStreamVersion, 0, len(m))
	for _, raw := range m {
		out = append(out, raw)
	}
	// rows are already naturally ordered by version when scanned; sort for
	// determinism since we iterate a map.
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && out[j].Version < out[j-1].Version; j-- {
			out[j], out[j-1] = out[j-1], out[j]
		}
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
	raw := eventstore.RawEventStreamVersion{
		StreamID:             mustKey(id),
		Version:              golphin.Version(version),
		Schema:               q.values[2].(string),
		Data:                 q.values[3].([]byte),
		TotalEvents:          q.values[4].(int),
		FirstEventOccurredOn: q.values[5].(time.Time),
		LastEventOccurredOn:  q.values[6].(time.Time),
	}
	q.s.put(table, raw)
	dest["[applied]"] = true
	return true, nil
}

func (q *fakeQuery) Scan(dest ...interface{}) error {
	// Only used for "SELECT max(version) ..." in this repository.
	table := fromTable(q.stmt)
	id := q.values[0].(string)
	var max int64
	for _, raw := range q.s.versions(table, id) {
		if v := raw.Version.ToInt64(); v > max {
			max = v
		}
	}
	*(dest[0].(*int64)) = max
	return nil
}

func (q *fakeQuery) Iter() Iter {
	table := fromTable(q.stmt)
	id := q.values[0].(string)

	var lo, hi int64
	var loSet, hiSet, loExcl bool
	idx := 1
	switch {
	case strings.Contains(q.stmt, "version >= "):
		lo = q.values[idx].(int64)
		loSet = true
		idx++
	case strings.Contains(q.stmt, "version > "):
		lo = q.values[idx].(int64)
		loSet = true
		loExcl = true
		idx++
	}
	if strings.Contains(q.stmt, "version <= ") {
		hi = q.values[idx].(int64)
		hiSet = true
	}

	var rows [][]interface{}
	for _, raw := range q.s.versions(table, id) {
		v := raw.Version.ToInt64()
		if loSet {
			if loExcl && v <= lo {
				continue
			}
			if !loExcl && v < lo {
				continue
			}
		}
		if hiSet && v > hi {
			continue
		}
		rows = append(rows, []interface{}{
			raw.StreamID.String(),
			raw.Version.ToInt64(),
			raw.Schema,
			raw.Data,
			raw.TotalEvents,
			raw.FirstEventOccurredOn,
			raw.LastEventOccurredOn,
		})
	}
	return &fakeIter{rows: rows}
}

type fakeIter struct {
	rows [][]interface{}
	idx  int
}

func (i *fakeIter) Scan(dest ...interface{}) bool {
	if i.idx >= len(i.rows) {
		return false
	}
	row := i.rows[i.idx]
	for j, d := range dest {
		switch p := d.(type) {
		case *string:
			*p = row[j].(string)
		case *int64:
			*p = row[j].(int64)
		case *int:
			*p = row[j].(int)
		case *[]byte:
			*p = row[j].([]byte)
		case *time.Time:
			*p = row[j].(time.Time)
		}
	}
	i.idx++
	return true
}

func (i *fakeIter) Close() error { return nil }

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

func TestAppendAndReadRoundTrip(t *testing.T) {
	repo := newRepo()
	ctx := context.Background()

	if err := repo.AppendToStream(ctx, testRaw(1)); err != nil {
		t.Fatalf("AppendToStream(1) error = %v", err)
	}
	if err := repo.AppendToStream(ctx, testRaw(2)); err != nil {
		t.Fatalf("AppendToStream(2) error = %v", err)
	}

	got, err := repo.ReadStream(ctx, testStreamID())
	if err != nil {
		t.Fatalf("ReadStream() error = %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("ReadStream() = %d versions, want 2", len(got))
	}
	if got[0].Version != 1 || got[1].Version != 2 {
		t.Fatalf("ReadStream() versions = %d, %d; want 1, 2", got[0].Version, got[1].Version)
	}
	if string(got[0].Data) != "data-1" || string(got[1].Data) != "data-2" {
		t.Fatalf("ReadStream() data = %q, %q; want data-1, data-2", got[0].Data, got[1].Data)
	}
	if !got[0].FirstEventOccurredOn.Equal(testTime) || !got[0].LastEventOccurredOn.Equal(testTime) {
		t.Fatalf("ReadStream() times = %v, %v; want %v", got[0].FirstEventOccurredOn, got[0].LastEventOccurredOn, testTime)
	}
	if got[0].Schema != "avro:test:1" || got[0].TotalEvents != 1 {
		t.Fatalf("ReadStream() schema/total = %q/%d; want avro:test:1/1", got[0].Schema, got[0].TotalEvents)
	}
	if got[0].StreamID != testStreamID() {
		t.Fatalf("ReadStream() streamId = %v, want %v", got[0].StreamID, testStreamID())
	}

	latest, err := repo.ReadLatestVersion(ctx, testStreamID())
	if err != nil {
		t.Fatalf("ReadLatestVersion() error = %v", err)
	}
	if latest != 2 {
		t.Fatalf("ReadLatestVersion() = %d, want 2", latest)
	}
}

func TestReadLatestVersionEmpty(t *testing.T) {
	repo := newRepo()
	got, err := repo.ReadLatestVersion(context.Background(), testStreamID())
	if err != nil {
		t.Fatalf("ReadLatestVersion() error = %v", err)
	}
	if got != golphin.MinVersion {
		t.Fatalf("ReadLatestVersion() = %d, want MinVersion (%d)", got, golphin.MinVersion)
	}
}

func TestReadStreamEmpty(t *testing.T) {
	repo := newRepo()
	got, err := repo.ReadStream(context.Background(), testStreamID())
	if err != nil {
		t.Fatalf("ReadStream() error = %v", err)
	}
	if got != nil {
		t.Fatalf("ReadStream() = %v, want nil", got)
	}
}

func TestReadStreamFilters(t *testing.T) {
	repo := newRepo()
	ctx := context.Background()
	for _, v := range []int64{1, 2, 3} {
		if err := repo.AppendToStream(ctx, testRaw(v)); err != nil {
			t.Fatalf("AppendToStream(%d) error = %v", v, err)
		}
	}

	after, err := repo.ReadStreamAfterVersion(ctx, testStreamID(), 1)
	if err != nil {
		t.Fatalf("ReadStreamAfterVersion() error = %v", err)
	}
	if len(after) != 2 || after[0].Version != 2 || after[1].Version != 3 {
		t.Fatalf("ReadStreamAfterVersion() = %v, want versions 2, 3", versions(after))
	}

	upTo, err := repo.ReadStreamUpToVersion(ctx, testStreamID(), 2)
	if err != nil {
		t.Fatalf("ReadStreamUpToVersion() error = %v", err)
	}
	if len(upTo) != 2 || upTo[0].Version != 1 || upTo[1].Version != 2 {
		t.Fatalf("ReadStreamUpToVersion() = %v, want versions 1, 2", versions(upTo))
	}

	rng, err := repo.ReadStreamRange(ctx, testStreamID(), golphin.NewVersionRange(2, 3))
	if err != nil {
		t.Fatalf("ReadStreamRange() error = %v", err)
	}
	if len(rng) != 2 || rng[0].Version != 2 || rng[1].Version != 3 {
		t.Fatalf("ReadStreamRange() = %v, want versions 2, 3", versions(rng))
	}
}

func TestAppendDuplicateReturnsConcurrencyError(t *testing.T) {
	repo := newRepo()
	ctx := context.Background()

	if err := repo.AppendToStream(ctx, testRaw(1)); err != nil {
		t.Fatalf("AppendToStream(1) error = %v", err)
	}

	err := repo.AppendToStream(ctx, testRaw(1))
	var conc eventstore.EventStoreOptimisticConcurrencyError
	if !errors.As(err, &conc) {
		t.Fatalf("expected EventStoreOptimisticConcurrencyError, got %v", err)
	}
	if conc.CurrentVersion != 1 {
		t.Fatalf("CurrentVersion = %d, want 1", conc.CurrentVersion)
	}
	if conc.StreamID != testStreamID() {
		t.Fatalf("StreamID = %v, want %v", conc.StreamID, testStreamID())
	}
}

func TestValidateSchema(t *testing.T) {
	repo := newRepo()
	if err := repo.ValidateSchema(context.Background()); err != nil {
		t.Fatalf("ValidateSchema() error = %v", err)
	}
}

func versions(rs []eventstore.RawEventStreamVersion) []golphin.Version {
	out := make([]golphin.Version, len(rs))
	for i, r := range rs {
		out[i] = r.Version
	}
	return out
}
