package golphin

import "testing"

func TestEventStreamAddTotalContains(t *testing.T) {
	id := testID("order-1")
	s := NewEventStream[testID, testEvent](id)

	esv1 := EventStreamVersion[testID, testEvent]{
		AggregateID: id,
		Version:     StartVersion,
		Events:      []testEvent{newTestEvent(id), newTestEvent(id)},
	}
	esv2 := EventStreamVersion[testID, testEvent]{
		AggregateID: id,
		Version:     StartVersion.Inc(),
		Events:      []testEvent{newTestEvent(id)},
	}

	s, err := s.Add(esv1)
	if err != nil {
		t.Fatalf("Add(esv1) unexpected error: %v", err)
	}
	s, err = s.Add(esv2)
	if err != nil {
		t.Fatalf("Add(esv2) unexpected error: %v", err)
	}

	if got := s.TotalEvents(); got != 3 {
		t.Fatalf("TotalEvents() = %d, want 3", got)
	}
	if !s.Contains(StartVersion) || !s.Contains(StartVersion.Inc()) {
		t.Fatal("expected both versions to be contained")
	}

	versions := s.Versions()
	if len(versions) != 2 {
		t.Fatalf("Versions() length = %d, want 2", len(versions))
	}
	if versions[0].Version != StartVersion {
		t.Fatalf("versions[0] = %d, want %d", versions[0].Version, StartVersion)
	}
}

func TestEventStreamAddMismatch(t *testing.T) {
	s := NewEventStream[testID, testEvent](testID("order-1"))
	esv := EventStreamVersion[testID, testEvent]{
		AggregateID: testID("order-2"),
		Version:     StartVersion,
	}
	if _, err := s.Add(esv); err == nil {
		t.Fatal("Add with mismatched id must fail")
	}
}

func TestEventStreamRemove(t *testing.T) {
	id := testID("order-1")
	s := NewEventStream[testID, testEvent](id)
	esv := EventStreamVersion[testID, testEvent]{
		AggregateID: id,
		Version:     StartVersion,
		Events:      []testEvent{newTestEvent(id)},
	}
	s, _ = s.Add(esv)

	s = s.Remove(StartVersion)
	if s.Contains(StartVersion) {
		t.Fatal("Remove must drop the version")
	}
	if s.TotalEvents() != 0 {
		t.Fatalf("TotalEvents() = %d, want 0", s.TotalEvents())
	}
}

func TestEventStreamAggregateID(t *testing.T) {
	s := NewEventStream[testID, testEvent](testID("order-1"))
	if got := s.AggregateID().String(); got != "order-1" {
		t.Fatalf("AggregateID() = %q, want %q", got, "order-1")
	}
}

func TestEventStreamRemoveMissing(t *testing.T) {
	id := testID("order-1")
	s := NewEventStream[testID, testEvent](id)
	esv := EventStreamVersion[testID, testEvent]{AggregateID: id, Version: StartVersion}
	s, _ = s.Add(esv)

	s = s.Remove(Version(99))
	if !s.Contains(StartVersion) {
		t.Fatal("removing a missing version must not affect others")
	}
}
