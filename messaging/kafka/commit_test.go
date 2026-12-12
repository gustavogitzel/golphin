package kafka

import (
	"testing"
	"time"
)

func TestToCommitDataByPartitionContiguous(t *testing.T) {
	now := time.Now()
	k := keyOf(tp("orders", 0, 0))
	current := map[partitionKey]int64{k: 5}
	pending := map[partitionKey][]KafkaMessageReference{}
	alwaysValid := func(KafkaMessageReference) bool { return true }

	refs := []KafkaMessageReference{
		testRef("orders", 0, 6, now),
		testRef("orders", 0, 5, now),
	}
	result := toCommitDataByPartition(refs, current, pending, alwaysValid)

	data := result[k]
	if len(data.ReadyToCommit) != 2 {
		t.Fatalf("ready = %d, want 2", len(data.ReadyToCommit))
	}
	if len(data.PendingCommit) != 0 {
		t.Fatalf("pending = %d, want 0", len(data.PendingCommit))
	}
}

func TestToCommitDataByPartitionGap(t *testing.T) {
	now := time.Now()
	k := keyOf(tp("orders", 0, 0))
	current := map[partitionKey]int64{k: 5}
	pending := map[partitionKey][]KafkaMessageReference{}
	alwaysValid := func(KafkaMessageReference) bool { return true }

	refs := []KafkaMessageReference{
		testRef("orders", 0, 7, now),
		testRef("orders", 0, 5, now),
		testRef("orders", 0, 8, now),
	}
	result := toCommitDataByPartition(refs, current, pending, alwaysValid)

	data := result[k]
	if len(data.ReadyToCommit) != 1 || data.ReadyToCommit[0].offset != 5 {
		t.Fatalf("ready = %v, want [5]", data.ReadyToCommit)
	}
	if len(data.PendingCommit) != 2 {
		t.Fatalf("pending = %d, want 2", len(data.PendingCommit))
	}
}

func TestToCommitDataByPartitionFiltersInvalid(t *testing.T) {
	now := time.Now()
	k := keyOf(tp("orders", 0, 0))
	current := map[partitionKey]int64{k: 5}
	pending := map[partitionKey][]KafkaMessageReference{}
	isValid := func(r KafkaMessageReference) bool { return r.offset != 6 }

	refs := []KafkaMessageReference{
		testRef("orders", 0, 5, now),
		testRef("orders", 0, 6, now), // invalid → filtered
		testRef("orders", 0, 7, now),
	}
	result := toCommitDataByPartition(refs, current, pending, isValid)

	// valid sorted = [5, 7]; index 0: 5==5 ready; index 1: 7==6 pending
	data := result[k]
	if len(data.ReadyToCommit) != 1 || data.ReadyToCommit[0].offset != 5 {
		t.Fatalf("ready = %v, want [5]", data.ReadyToCommit)
	}
	if len(data.PendingCommit) != 1 || data.PendingCommit[0].offset != 7 {
		t.Fatalf("pending = %v, want [7]", data.PendingCommit)
	}
}
