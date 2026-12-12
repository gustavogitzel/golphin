package kafka

import (
	"testing"
	"time"
)

func TestStateIsValid(t *testing.T) {
	state := NewKafkaMessageConsumerState()
	now := time.Now()
	k := keyOf(tp("orders", 0, 0))

	state.AssignPartitions(map[partitionKey]int64{k: 5})

	// assigned + offset >= current + polled after assignment → valid
	if !state.IsValid(testRef("orders", 0, 6, now.Add(time.Second))) {
		t.Fatal("ref should be valid")
	}

	// unassigned partition → invalid
	if state.IsValid(testRef("orders", 1, 6, now.Add(time.Second))) {
		t.Fatal("ref on unassigned partition should be invalid")
	}

	// offset below current → invalid
	if state.IsValid(testRef("orders", 0, 4, now.Add(time.Second))) {
		t.Fatal("ref below current offset should be invalid")
	}

	// polled before assignment → invalid
	if state.IsValid(testRef("orders", 0, 6, now.Add(-time.Second))) {
		t.Fatal("ref polled before assignment should be invalid")
	}
}

func TestStateRevoke(t *testing.T) {
	state := NewKafkaMessageConsumerState()
	now := time.Now()
	k := keyOf(tp("orders", 0, 0))

	state.AssignPartitions(map[partitionKey]int64{k: 5})
	if !state.IsValid(testRef("orders", 0, 6, now.Add(time.Second))) {
		t.Fatal("ref should be valid before revoke")
	}

	state.RevokePartitions(map[partitionKey]struct{}{k: {}})
	if state.IsValid(testRef("orders", 0, 6, now.Add(time.Second))) {
		t.Fatal("ref should be invalid after revoke")
	}
}

func TestStateAddCurrentOffsets(t *testing.T) {
	state := NewKafkaMessageConsumerState()
	now := time.Now()
	k := keyOf(tp("orders", 0, 0))

	state.AssignPartitions(map[partitionKey]int64{k: 0})
	state.AddCurrentOffsets(map[partitionKey]int64{k: 10})

	if state.IsValid(testRef("orders", 0, 9, now.Add(time.Second))) {
		t.Fatal("ref below advanced current offset should be invalid")
	}
	if !state.IsValid(testRef("orders", 0, 10, now.Add(time.Second))) {
		t.Fatal("ref at advanced current offset should be valid")
	}
}

func TestDedupSorted(t *testing.T) {
	now := time.Now()
	refs := []KafkaMessageReference{
		testRef("orders", 0, 9, now),
		testRef("orders", 0, 5, now),
		testRef("orders", 0, 5, now), // dup
		testRef("orders", 0, 7, now),
	}
	got := dedupSorted(refs)
	if len(got) != 3 {
		t.Fatalf("dedup len = %d, want 3", len(got))
	}
	if got[0].offset != 5 || got[1].offset != 7 || got[2].offset != 9 {
		t.Fatalf("order = %d,%d,%d, want 5,7,9", got[0].offset, got[1].offset, got[2].offset)
	}
}
