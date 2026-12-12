package golphin

import "testing"

func TestTakeSnapshot(t *testing.T) {
	inst := AggregateInstance[testID, testRoot]{Root: testRoot{id: testID("order-1")}, Version: Version(3)}
	snap := TakeSnapshot(inst)
	if snap.Root != inst.Root {
		t.Fatal("snapshot root must equal instance root")
	}
	if snap.Version != inst.Version {
		t.Fatalf("snapshot version = %d, want %d", snap.Version, inst.Version)
	}
	if snap.TakenOn.IsZero() {
		t.Fatal("snapshot TakenOn must be set")
	}
}
