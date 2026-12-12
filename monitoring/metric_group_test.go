package monitoring

import "testing"

func TestGroupForPackage(t *testing.T) {
	tests := map[string]string{
		"github.com/gustavogitzel/golphin/commandbus":                "commandbus",
		"github.com/gustavogitzel/golphin/commandbus/autoconfigure":  "commandbus",
		"github.com/gustavogitzel/golphin/eventstore/postgresql":     "eventstore",
		"github.com/gustavogitzel/golphin/serialization":             "serialization",
		"github.com/gustavogitzel/golphin/serialization/schemastore": "schemastore",
		"github.com/gustavogitzel/golphin/serialization/avro":        "serialization",
		"github.com/gustavogitzel/golphin/projection":                "projection",
		"github.com/other/package":                                   "",
	}
	for pkg, want := range tests {
		g, ok := GroupForPackage(pkg)
		if want == "" {
			if ok {
				t.Fatalf("GroupForPackage(%q) = %q, want no match", pkg, g.ID)
			}
			continue
		}
		if !ok || g.ID != want {
			t.Fatalf("GroupForPackage(%q) = %q, want %q", pkg, g.ID, want)
		}
	}
}

func TestGroupByID(t *testing.T) {
	if _, ok := GroupByID("commandbus"); !ok {
		t.Fatal("GroupByID(commandbus) = not found")
	}
	if _, ok := GroupByID("nope"); ok {
		t.Fatal("GroupByID(nope) = found, want not found")
	}
}

func TestAllGroupsHaveMetrics(t *testing.T) {
	for _, g := range Groups {
		if len(g.Metrics) == 0 {
			t.Fatalf("group %q has no metrics", g.ID)
		}
		if g.Title == "" {
			t.Fatalf("group %q has empty title", g.ID)
		}
	}
}
