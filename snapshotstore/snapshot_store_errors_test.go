package snapshotstore

import (
	"context"
	"errors"
	"testing"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/serialization"
)

type failingSerializer struct{}

func (failingSerializer) Serialize(context.Context, any) (serialization.SerializedData, error) {
	return serialization.SerializedData{}, errors.New("serialize boom")
}

type failingDeserializer struct{}

func (failingDeserializer) Deserialize(context.Context, serialization.SerializedData, any) error {
	return errors.New("deserialize boom")
}

func readNeverAccessControl() SnapshotStoreAccessControl {
	return SnapshotStoreAccessControl{
		Read: SnapshotStoreReadAccessMode{
			Policy:  SnapshotStoreReadAccessPolicyNever,
			Rewrite: SnapshotStoreRewriteAccessMode{Policy: SnapshotStoreRewriteAccessPolicyNever},
		},
		Write: SnapshotStoreWriteAccessMode{Policy: SnapshotStoreWriteAccessPolicyAlways},
	}
}

func writeNeverAccessControl() SnapshotStoreAccessControl {
	return SnapshotStoreAccessControl{
		Read: SnapshotStoreReadAccessMode{
			Policy:  SnapshotStoreReadAccessPolicyAlways,
			Rewrite: SnapshotStoreRewriteAccessMode{Policy: SnapshotStoreRewriteAccessPolicyNever},
		},
		Write: SnapshotStoreWriteAccessMode{Policy: SnapshotStoreWriteAccessPolicyNever},
	}
}

func TestReadAccessControlNever(t *testing.T) {
	store := newTestStore(newMockRepository(), readNeverAccessControl())

	_, err := FindSnapshot[testID, testRoot](context.Background(), store, testID("agg-1"), golphin.StartVersion)
	var rae SnapshotStoreReadAccessControlError
	if !errors.As(err, &rae) {
		t.Fatalf("err = %v, want ReadAccessControlError", err)
	}
}

func TestWriteAccessControlNever(t *testing.T) {
	store := newTestStore(newMockRepository(), writeNeverAccessControl())

	err := SaveSnapshot(context.Background(), store, testSnapshot(testID("agg-1"), golphin.StartVersion, "a"))
	var wae SnapshotStoreWriteAccessControlError
	if !errors.As(err, &wae) {
		t.Fatalf("err = %v, want WriteAccessControlError", err)
	}
}

func TestSerializerError(t *testing.T) {
	store, _ := NewSnapshotStore(SnapshotStoreConfig{
		ID:                  "s1",
		AccessControl:       permissiveAccessControl(),
		Repository:          newMockRepository(),
		Serializer:          failingSerializer{},
		Deserializer:        jsonDeserializer{},
		AggregateRegistry:   newTestRegistry(),
		SupportedAggregates: map[string]struct{}{"test": {}},
	})

	err := SaveSnapshot(context.Background(), store, testSnapshot(testID("agg-1"), golphin.StartVersion, "a"))
	var ser SnapshotStoreSerializerError
	if !errors.As(err, &ser) {
		t.Fatalf("err = %v, want SerializerError", err)
	}
}

func TestDeserializerError(t *testing.T) {
	store, _ := NewSnapshotStore(SnapshotStoreConfig{
		ID:                  "s1",
		AccessControl:       permissiveAccessControl(),
		Repository:          newMockRepository(),
		Serializer:          jsonSerializer{},
		Deserializer:        failingDeserializer{},
		AggregateRegistry:   newTestRegistry(),
		SupportedAggregates: map[string]struct{}{"test": {}},
	})

	id := testID("agg-1")
	// Save is fine (serializer works); the read fails on deserialization.
	repo := newMockRepository()
	store.repository = repo
	_ = repo.SaveSnapshot(context.Background(), RawAggregateSnapshot{
		SnapshotID: golphin.AggregateKey{AggregateType: "test", AggregateID: "agg-1"},
		Version:    golphin.StartVersion,
		Schema:     "json:jackson:test:1",
		Data:       []byte("{}"),
	})

	_, err := FindSnapshot[testID, testRoot](context.Background(), store, id, golphin.StartVersion)
	var der SnapshotStoreDeserializerError
	if !errors.As(err, &der) {
		t.Fatalf("err = %v, want DeserializerError", err)
	}
}

func TestRegistryMismatch(t *testing.T) {
	store := newTestStore(newMockRepository(), permissiveAccessControl())
	reg, _ := NewSnapshotStoreRegistry(SnapshotStoreRegistryConfig{
		AggregateRegistry: newTestRegistry(),
		SnapshotStores:    []*SnapshotStore{store},
	})

	// orderID is registered but not supported by the store.
	_, err := RegistryFindLatestVersion(context.Background(), reg, orderID("o-1"))
	if err == nil {
		t.Fatal("expected error for unsupported aggregate")
	}
}

func TestRegistryFailureDependencyValidation(t *testing.T) {
	a := buildRegistryStore("a", 0, newMockRepository(), readAccessControl(SnapshotStoreReadAccessPolicyFail, SnapshotStoreRewriteAccessPolicyNever, SnapshotStoreWriteAccessPolicyAlways))
	b := buildRegistryStore("b", 1, newMockRepository(), readAccessControl(SnapshotStoreReadAccessPolicyFail, SnapshotStoreRewriteAccessPolicyNever, SnapshotStoreWriteAccessPolicyAlways))

	_, err := NewSnapshotStoreRegistry(SnapshotStoreRegistryConfig{
		AggregateRegistry: newTestRegistry(),
		SnapshotStores:    []*SnapshotStore{a, b},
	})
	if err == nil {
		t.Fatal("failure dependency without allowFailure must fail validation")
	}
}

func TestRegistryDeleteFanOut(t *testing.T) {
	repoA := newMockRepository()
	repoB := newMockRepository()
	a := buildRegistryStore("a", 0, repoA, readAccessControl(SnapshotStoreReadAccessPolicyAlways, SnapshotStoreRewriteAccessPolicyNever, SnapshotStoreWriteAccessPolicyAlways))
	b := buildRegistryStore("b", 1, repoB, readAccessControl(SnapshotStoreReadAccessPolicyAlways, SnapshotStoreRewriteAccessPolicyNever, SnapshotStoreWriteAccessPolicyAlways))
	reg, _ := NewSnapshotStoreRegistry(SnapshotStoreRegistryConfig{
		AggregateRegistry: newTestRegistry(), SnapshotStores: []*SnapshotStore{a, b},
	})

	id := testID("agg-1")
	save(t, a, id, golphin.StartVersion, "a")
	save(t, b, id, golphin.StartVersion, "a")

	if err := RegistryDeleteSnapshots(context.Background(), reg, id); err != nil {
		t.Fatalf("RegistryDeleteSnapshots error: %v", err)
	}
	if repoA.removes != 1 || repoB.removes != 1 {
		t.Fatalf("delete fan-out = a:%d b:%d, want 1 1", repoA.removes, repoB.removes)
	}
}

func TestSnapshotStoreConcurrencyErrorUnwrap(t *testing.T) {
	cause := errors.New("boom")
	key := golphin.AggregateKey{AggregateType: "test", AggregateID: "agg-1"}
	oc := SnapshotStoreOptimisticConcurrencyError{SnapshotID: key, CurrentVersion: 5, Cause: cause}
	ce := SnapshotStoreConcurrencyError{ID: "s1", AggregateKey: key, Cause: oc}

	if !errors.Is(ce, cause) {
		t.Fatal("ConcurrencyError must unwrap to the root cause")
	}
	if !errors.Is(ce, golphin.ErrConcurrencyConflict) {
		t.Fatal("ConcurrencyError must unwrap to golphin.ErrConcurrencyConflict")
	}
}
