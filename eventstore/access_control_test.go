package eventstore

import "testing"

func TestNewEventStoreWriteConstraintsValidation(t *testing.T) {
	cases := []struct {
		size  int64
		vsize int
		bytes int
		want  bool
	}{
		{0, 10, 10, true},
		{10, 0, 10, true},
		{10, 10, 0, true},
		{10, 10, 10, false},
	}
	for _, c := range cases {
		_, err := NewEventStoreWriteConstraints(c.size, c.vsize, c.bytes)
		if (err != nil) != c.want {
			t.Fatalf("NewEventStoreWriteConstraints(%d,%d,%d) err = %v, wantErr %v", c.size, c.vsize, c.bytes, err, c.want)
		}
	}
}

func TestNewEventStoreValidation(t *testing.T) {
	repo := newMockRepository()
	base := EventStoreConfig{
		ID:                  "s1",
		Priority:            0,
		AccessControl:       permissiveAccessControl(),
		Repository:          repo,
		Serializer:          jsonSerializer{},
		Deserializer:        jsonDeserializer{},
		AggregateRegistry:   newTestRegistry(),
		SupportedAggregates: map[string]struct{}{"test": {}},
	}

	if _, err := NewEventStore(base); err != nil {
		t.Fatalf("valid config must build, got %v", err)
	}

	tests := []struct {
		name   string
		mutate func(*EventStoreConfig)
		want   string
	}{
		{"id", func(c *EventStoreConfig) { c.ID = "" }, "id must be configured"},
		{"repository", func(c *EventStoreConfig) { c.Repository = nil }, "repository must be configured"},
		{"serializer", func(c *EventStoreConfig) { c.Serializer = nil }, "serializer must be configured"},
		{"deserializer", func(c *EventStoreConfig) { c.Deserializer = nil }, "deserializer must be configured"},
		{"registry", func(c *EventStoreConfig) { c.AggregateRegistry = nil }, "aggregateRegistry must be configured"},
		{"aggregates", func(c *EventStoreConfig) { c.SupportedAggregates = nil }, "at least one aggregate must be supported"},
	}
	for _, tt := range tests {
		cfg := base
		tt.mutate(&cfg)
		_, err := NewEventStore(cfg)
		if err == nil || err.Error() != tt.want {
			t.Fatalf("%s: err = %v, want %q", tt.name, err, tt.want)
		}
	}
}
