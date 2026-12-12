package metrics

import (
	"slices"
	"testing"
)

func TestMetricLabelsOrderAndDedup(t *testing.T) {
	labels := NewMetricLabels(
		MetricLabel{Name: "b", Value: "2"},
		MetricLabel{Name: "a", Value: "1"},
		MetricLabel{Name: "a", Value: "1-override"},
	)
	got := labels.Labels()
	want := []MetricLabel{
		{Name: "a", Value: "1-override"},
		{Name: "b", Value: "2"},
	}
	if !slices.Equal(got, want) {
		t.Fatalf("Labels() = %v, want %v", got, want)
	}
	if labels.Len() != 2 {
		t.Fatalf("Len() = %d, want 2", labels.Len())
	}
}

func TestMetricLabelsImmutability(t *testing.T) {
	base := NewMetricLabels(MetricLabel{Name: "a", Value: "1"})
	derived := base.With(MetricLabel{Name: "b", Value: "2"})

	if base.Len() != 1 {
		t.Fatalf("base Len() = %d, want 1 (must not mutate)", base.Len())
	}
	if derived.Len() != 2 {
		t.Fatalf("derived Len() = %d, want 2", derived.Len())
	}

	got := derived.Labels()
	got[0] = MetricLabel{Name: "x", Value: "y"}
	if derived.Labels()[0].Name != "a" {
		t.Fatal("Labels() must return a copy")
	}
}

func TestMetricLabelsMerge(t *testing.T) {
	a := NewMetricLabels(MetricLabel{Name: "a", Value: "1"})
	b := NewMetricLabels(MetricLabel{Name: "a", Value: "2"}, MetricLabel{Name: "b", Value: "3"})
	merged := a.Merge(b)

	got := merged.Labels()
	want := []MetricLabel{
		{Name: "a", Value: "2"}, // b wins on name conflict
		{Name: "b", Value: "3"},
	}
	if !slices.Equal(got, want) {
		t.Fatalf("Merge = %v, want %v", got, want)
	}
}

func TestMetricLabelsZeroValueEmpty(t *testing.T) {
	var m MetricLabels
	if m.Len() != 0 {
		t.Fatalf("zero value Len() = %d, want 0", m.Len())
	}
}
