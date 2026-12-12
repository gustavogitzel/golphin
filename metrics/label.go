package metrics

import (
	"cmp"
	"slices"
)

// MetricLabel is a name/value pair attached to a metric.
type MetricLabel struct {
	Name  string
	Value string
}

// MetricLabels is an immutable, ordered collection of MetricLabel, deduped by
// name (the last value wins). The zero value is empty.
type MetricLabels struct {
	labels []MetricLabel
}

// NewMetricLabels builds MetricLabels from the given labels.
func NewMetricLabels(labels ...MetricLabel) MetricLabels {
	return MetricLabels{}.WithLabels(labels...)
}

// WithLabels returns a copy with the given labels merged in (later labels win
// on name conflicts).
func (m MetricLabels) WithLabels(labels ...MetricLabel) MetricLabels {
	merged := make(map[string]MetricLabel, len(m.labels)+len(labels))
	for _, l := range m.labels {
		merged[l.Name] = l
	}
	for _, l := range labels {
		merged[l.Name] = l
	}
	out := make([]MetricLabel, 0, len(merged))
	for _, l := range merged {
		out = append(out, l)
	}
	slices.SortFunc(out, func(a, b MetricLabel) int { return cmp.Compare(a.Name, b.Name) })
	return MetricLabels{labels: out}
}

// With returns a copy with label added (replacing the same name).
func (m MetricLabels) With(label MetricLabel) MetricLabels {
	return m.WithLabels(label)
}

// Merge returns a copy with all labels from other merged in (other wins on
// name conflicts).
func (m MetricLabels) Merge(other MetricLabels) MetricLabels {
	return m.WithLabels(other.labels...)
}

// Labels returns a copy of the labels in name order.
func (m MetricLabels) Labels() []MetricLabel {
	out := make([]MetricLabel, len(m.labels))
	copy(out, m.labels)
	return out
}

// Len returns the number of labels.
func (m MetricLabels) Len() int { return len(m.labels) }

// MetricLabelProvider exposes labels for a domain object. A command, query or
// event can implement it to attach custom metric labels.
type MetricLabelProvider interface {
	MetricLabels() MetricLabels
}
