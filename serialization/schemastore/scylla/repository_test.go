package scylla

import (
	"context"
	"errors"
	"sort"
	"strings"
	"testing"

	"github.com/gocql/gocql"

	"github.com/gustavogitzel/golphin/serialization"
	"github.com/gustavogitzel/golphin/serialization/schemastore"
)

const tableName = "schemas"

func testSchemaID() schemastore.SchemaID {
	return schemastore.SchemaID{
		Encoding:   serialization.JSON,
		Provider:   serialization.AVRO,
		SchemaType: "TestEvent",
	}
}

func newRepo() *Repository {
	return &Repository{db: newFakeSession(), tableName: tableName}
}

// fakeSession is an in-memory gocql seam: table -> id -> version -> definition.
type fakeSession struct {
	rows map[string]map[string]map[string]string
}

func newFakeSession() *fakeSession {
	return &fakeSession{rows: map[string]map[string]map[string]string{}}
}

func (f *fakeSession) Query(stmt string, values ...interface{}) Query {
	return &fakeQuery{s: f, stmt: stmt, values: values}
}

func (f *fakeSession) put(table, id, version, definition string) {
	if f.rows[table] == nil {
		f.rows[table] = map[string]map[string]string{}
	}
	if f.rows[table][id] == nil {
		f.rows[table][id] = map[string]string{}
	}
	f.rows[table][id][version] = definition
}

func (f *fakeSession) get(table, id, version string) (string, bool) {
	m, ok := f.rows[table][id]
	if !ok {
		return "", false
	}
	def, ok := m[version]
	return def, ok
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
	version := q.values[1].(string)
	if _, ok := q.s.get(table, id, version); ok {
		dest["[applied]"] = false
		return false, nil
	}
	q.s.put(table, id, version, q.values[2].(string))
	dest["[applied]"] = true
	return true, nil
}

func (q *fakeQuery) Scan(dest ...interface{}) error {
	table := fromTable(q.stmt)
	id := q.values[0].(string)
	version := q.values[1].(string)
	definition, ok := q.s.get(table, id, version)
	if !ok {
		return gocql.ErrNotFound
	}
	*(dest[0].(*string)) = definition
	return nil
}

func (q *fakeQuery) Iter() Iter {
	table := fromTable(q.stmt)
	id := q.values[0].(string)

	versions := make([]string, 0)
	m := q.s.rows[table][id]
	for v := range m {
		versions = append(versions, v)
	}
	sort.Strings(versions)

	var rows [][]interface{}
	for _, v := range versions {
		rows = append(rows, []interface{}{v, m[v]})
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
		*(d.(*string)) = row[j].(string)
	}
	i.idx++
	return true
}

func (i *fakeIter) Close() error { return nil }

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

func TestSaveAndGetRoundTrip(t *testing.T) {
	repo := newRepo()
	ctx := context.Background()
	id := testSchemaID()

	if err := repo.Save(ctx, id, "v1", `{"type":"record"}`); err != nil {
		t.Fatalf("Save(v1) error = %v", err)
	}

	got, err := repo.Get(ctx, id, "v1")
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if got != `{"type":"record"}` {
		t.Fatalf("Get() = %q, want %q", got, `{"type":"record"}`)
	}
}

func TestGetAbsent(t *testing.T) {
	repo := newRepo()
	got, err := repo.Get(context.Background(), testSchemaID(), "v1")
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if got != "" {
		t.Fatalf("Get() = %q, want empty", got)
	}
}

func TestListVersions(t *testing.T) {
	repo := newRepo()
	ctx := context.Background()
	id := testSchemaID()

	for _, v := range []string{"v1", "v2", "v3"} {
		if err := repo.Save(ctx, id, serialization.SchemaVersion(v), serialization.SchemaDefinition("def-"+v)); err != nil {
			t.Fatalf("Save(%s) error = %v", v, err)
		}
	}

	got, err := repo.ListVersions(ctx, id)
	if err != nil {
		t.Fatalf("ListVersions() error = %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("ListVersions() = %d versions, want 3", len(got))
	}
	if got["v1"] != "def-v1" || got["v2"] != "def-v2" || got["v3"] != "def-v3" {
		t.Fatalf("ListVersions() = %v, want def-v1, def-v2, def-v3", got)
	}
}

func TestSaveDuplicateReturnsConcurrencyError(t *testing.T) {
	repo := newRepo()
	ctx := context.Background()
	id := testSchemaID()

	if err := repo.Save(ctx, id, "v1", "definition-a"); err != nil {
		t.Fatalf("Save(v1) error = %v", err)
	}

	err := repo.Save(ctx, id, "v1", "definition-b")
	var conc schemastore.SchemaConcurrencyError
	if !errors.As(err, &conc) {
		t.Fatalf("expected SchemaConcurrencyError, got %v", err)
	}
	if conc.RegisteredSchemaDefinition != "definition-a" {
		t.Fatalf("RegisteredSchemaDefinition = %q, want definition-a", conc.RegisteredSchemaDefinition)
	}
	if conc.ID != id || conc.Version != "v1" {
		t.Fatalf("SchemaConcurrencyError id/version = %v/%v, want %v/v1", conc.ID, conc.Version, id)
	}
}

func TestValidateSchema(t *testing.T) {
	repo := newRepo()
	if err := repo.ValidateSchema(context.Background()); err != nil {
		t.Fatalf("ValidateSchema() error = %v", err)
	}
}
