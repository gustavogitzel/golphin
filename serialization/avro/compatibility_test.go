package avro

import (
	"testing"

	"github.com/gustavogitzel/golphin/serialization"
	"github.com/hamba/avro/v2"
)

func parse(t *testing.T, s string) avro.Schema {
	t.Helper()
	schema, err := avro.Parse(s)
	if err != nil {
		t.Fatalf("parse %s: %v", s, err)
	}
	return schema
}

func TestCanReadPromotion(t *testing.T) {
	cases := []struct {
		reader string
		writer string
		want   bool
	}{
		{`{"type":"long"}`, `{"type":"int"}`, true},
		{`{"type":"double"}`, `{"type":"float"}`, true},
		{`{"type":"float"}`, `{"type":"int"}`, true},
		{`{"type":"bytes"}`, `{"type":"string"}`, true},
		{`{"type":"int"}`, `{"type":"string"}`, false},
		{`{"type":"int"}`, `{"type":"long"}`, false},
	}
	for _, c := range cases {
		if got := canRead(parse(t, c.reader), parse(t, c.writer)); got != c.want {
			t.Fatalf("canRead(%s, %s) = %v, want %v", c.reader, c.writer, got, c.want)
		}
	}
}

func TestCanReadArray(t *testing.T) {
	reader := parse(t, `{"type":"array","items":"string"}`)
	writer := parse(t, `{"type":"array","items":"string"}`)
	if !canRead(reader, writer) {
		t.Fatal("array(string) reader must read array(string) writer")
	}
	bad := parse(t, `{"type":"array","items":"int"}`)
	if canRead(reader, bad) {
		t.Fatal("array(string) reader must not read array(int) writer")
	}
}

func TestCanReadMap(t *testing.T) {
	reader := parse(t, `{"type":"map","values":"long"}`)
	writer := parse(t, `{"type":"map","values":"int"}`)
	if !canRead(reader, writer) {
		t.Fatal("map(long) reader must read map(int) writer (promotion)")
	}
}

func TestCanReadEnum(t *testing.T) {
	reader := parse(t, `{"type":"enum","name":"E","symbols":["A","B","C"]}`)
	writer := parse(t, `{"type":"enum","name":"E","symbols":["A","B"]}`)
	if !canRead(reader, writer) {
		t.Fatal("enum reader with superset symbols must read subset writer")
	}
	bad := parse(t, `{"type":"enum","name":"E","symbols":["A","B","D"]}`)
	if canRead(reader, bad) {
		t.Fatal("enum reader without writer symbol must not read")
	}
}

func TestCanReadUnion(t *testing.T) {
	reader := parse(t, `["null","string"]`)
	writer := parse(t, `"string"`)
	if !canRead(reader, writer) {
		t.Fatal("union reader must read member writer")
	}
	bad := parse(t, `["null","int"]`)
	if canRead(reader, bad) {
		t.Fatal("union without string must not read string writer")
	}
}

func TestCanReadFixed(t *testing.T) {
	reader := parse(t, `{"type":"fixed","name":"F","size":8}`)
	writer := parse(t, `{"type":"fixed","name":"F","size":8}`)
	if !canRead(reader, writer) {
		t.Fatal("same fixed must read")
	}
	bad := parse(t, `{"type":"fixed","name":"F","size":16}`)
	if canRead(reader, bad) {
		t.Fatal("different fixed size must not read")
	}
}

func TestCompatibilityModes(t *testing.T) {
	base := `{"type":"record","name":"T","fields":[{"name":"a","type":"string"}]}`
	added := `{"type":"record","name":"T","fields":[{"name":"a","type":"string"},{"name":"b","type":"int","default":0}]}`

	checker := NewCompatibilityProvider(serialization.BINARY)

	// backward: reader (new=added) reads writer (old=base) → ok
	if err := checker.CheckCompatibility(
		serialization.SchemaDefinition(added),
		map[serialization.SchemaVersion]serialization.SchemaDefinition{"1": serialization.SchemaDefinition(base)},
		serialization.BackwardTransitive,
	); err != nil {
		t.Fatalf("backward: %v", err)
	}

	// forward: writer (new=added) read by reader (old=base) → ok (ignores extra)
	if err := checker.CheckCompatibility(
		serialization.SchemaDefinition(added),
		map[serialization.SchemaVersion]serialization.SchemaDefinition{"1": serialization.SchemaDefinition(base)},
		serialization.ForwardTransitive,
	); err != nil {
		t.Fatalf("forward: %v", err)
	}

	// full: requires both → ok here
	if err := checker.CheckCompatibility(
		serialization.SchemaDefinition(added),
		map[serialization.SchemaVersion]serialization.SchemaDefinition{"1": serialization.SchemaDefinition(base)},
		serialization.FullTransitive,
	); err != nil {
		t.Fatalf("full: %v", err)
	}
}

func TestCompatibilityFullFails(t *testing.T) {
	// changed field type without default breaks backward
	current := `{"type":"record","name":"T","fields":[{"name":"a","type":"string"}]}`
	old := `{"type":"record","name":"T","fields":[{"name":"a","type":"int"}]}`

	checker := NewCompatibilityProvider(serialization.BINARY)
	err := checker.CheckCompatibility(
		serialization.SchemaDefinition(current),
		map[serialization.SchemaVersion]serialization.SchemaDefinition{"1": serialization.SchemaDefinition(old)},
		serialization.FullTransitive,
	)
	if err == nil {
		t.Fatal("full transitive must fail on type change")
	}
}
