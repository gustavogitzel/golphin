package eventstore

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/gustavogitzel/golphin"
)

func appendVersion(t *testing.T, store *EventStore, id testID, version golphin.Version, value string) {
	t.Helper()
	esv := golphin.EventStreamVersion[testID, testEvent]{
		AggregateID: id,
		Version:     version,
		Events:      []testEvent{newTestEvent(id, value)},
	}
	if err := AppendToStream(context.Background(), store, esv); err != nil {
		t.Fatalf("AppendToStream version %d: %v", version, err)
	}
}

func TestEventStoreAppendLoadRoundTrip(t *testing.T) {
	repo := newMockRepository()
	store := newTestStore(repo, permissiveAccessControl())
	id := testID("agg-1")

	esv := golphin.EventStreamVersion[testID, testEvent]{
		AggregateID: id,
		Version:     golphin.StartVersion,
		Events:      []testEvent{newTestEvent(id, "a"), newTestEvent(id, "b")},
	}
	if err := AppendToStream(context.Background(), store, esv); err != nil {
		t.Fatalf("AppendToStream error: %v", err)
	}

	if repo.appendedCount() != 1 {
		t.Fatalf("appends = %d, want 1", repo.appendedCount())
	}
	raw := repo.appends[0]
	if raw.Version != golphin.StartVersion {
		t.Fatalf("raw version = %d, want %d", raw.Version, golphin.StartVersion)
	}
	if raw.TotalEvents != 2 {
		t.Fatalf("raw totalEvents = %d, want 2", raw.TotalEvents)
	}
	if raw.StreamID.String() != "test:agg-1" {
		t.Fatalf("raw streamId = %q, want %q", raw.StreamID.String(), "test:agg-1")
	}

	stream, err := LoadEventStream[testID, testEvent](context.Background(), store, id)
	if err != nil {
		t.Fatalf("LoadEventStream error: %v", err)
	}
	versions := stream.Versions()
	if len(versions) != 1 {
		t.Fatalf("versions = %d, want 1", len(versions))
	}
	if len(versions[0].Events) != 2 {
		t.Fatalf("events = %d, want 2", len(versions[0].Events))
	}
	if versions[0].Events[0].Value != "a" || versions[0].Events[1].Value != "b" {
		t.Fatalf("events = %q, %q; want a, b", versions[0].Events[0].Value, versions[0].Events[1].Value)
	}
}

func TestEventStoreAppendEmptyNoOp(t *testing.T) {
	repo := newMockRepository()
	store := newTestStore(repo, permissiveAccessControl())

	esv := golphin.EventStreamVersion[testID, testEvent]{
		AggregateID: testID("agg-1"),
		Version:     golphin.StartVersion,
	}
	if err := AppendToStream(context.Background(), store, esv); err != nil {
		t.Fatalf("AppendToStream error: %v", err)
	}
	if repo.appendedCount() != 0 {
		t.Fatal("empty append must not call the repository")
	}
}

func TestEventStoreAppendInvalidVersion(t *testing.T) {
	repo := newMockRepository()
	store := newTestStore(repo, permissiveAccessControl())

	esv := golphin.EventStreamVersion[testID, testEvent]{
		AggregateID: testID("agg-1"),
		Version:     golphin.MinVersion,
		Events:      []testEvent{newTestEvent(testID("agg-1"), "a")},
	}
	err := AppendToStream(context.Background(), store, esv)
	var ive golphin.InvalidVersionError
	if !errors.As(err, &ive) {
		t.Fatalf("err = %v, want InvalidVersionError", err)
	}
}

func TestEventStoreUnsupportedAggregate(t *testing.T) {
	repo := newMockRepository()
	registry := newRegistryWith("test", "order")
	store, _ := NewEventStore(EventStoreConfig{
		ID:                  "s1",
		AccessControl:       permissiveAccessControl(),
		Repository:          repo,
		Serializer:          jsonSerializer{},
		Deserializer:        jsonDeserializer{},
		AggregateRegistry:   registry,
		SupportedAggregates: map[string]struct{}{"test": {}},
	})

	esv := golphin.EventStreamVersion[orderID, testEvent]{
		AggregateID: orderID("order-1"),
		Version:     golphin.StartVersion,
		Events:      []testEvent{newTestEvent(testID("order-1"), "a")},
	}
	err := AppendToStream(context.Background(), store, esv)
	var uae EventStoreUnsupportedAggregateError
	if !errors.As(err, &uae) {
		t.Fatalf("err = %v, want UnsupportedAggregateError", err)
	}
}

func TestEventStoreConcurrency(t *testing.T) {
	repo := newMockRepository()
	repo.appendErr = EventStoreOptimisticConcurrencyError{
		StreamID:       golphin.AggregateKey{AggregateType: "test", AggregateID: "agg-1"},
		CurrentVersion: 5,
	}
	store := newTestStore(repo, permissiveAccessControl())

	esv := golphin.EventStreamVersion[testID, testEvent]{
		AggregateID: testID("agg-1"),
		Version:     golphin.StartVersion,
		Events:      []testEvent{newTestEvent(testID("agg-1"), "a")},
	}
	err := AppendToStream(context.Background(), store, esv)
	var ce EventStoreConcurrencyError
	if !errors.As(err, &ce) {
		t.Fatalf("err = %v, want EventStoreConcurrencyError", err)
	}
	if ce.ExpectedVersion != golphin.MinVersion {
		t.Fatalf("expectedVersion = %d, want %d", ce.ExpectedVersion, golphin.MinVersion)
	}
	if ce.CurrentVersion != 5 {
		t.Fatalf("currentVersion = %d, want 5", ce.CurrentVersion)
	}
}

func TestEventStoreFindLatestVersion(t *testing.T) {
	repo := newMockRepository()
	store := newTestStore(repo, permissiveAccessControl())
	id := testID("agg-1")

	appendVersion(t, store, id, golphin.StartVersion, "a")
	appendVersion(t, store, id, golphin.StartVersion.Inc(), "b")

	version, err := FindLatestVersion(context.Background(), store, id)
	if err != nil {
		t.Fatalf("FindLatestVersion error: %v", err)
	}
	if version != golphin.StartVersion.Inc() {
		t.Fatalf("version = %d, want %d", version, golphin.StartVersion.Inc())
	}
}

func TestEventStoreLoadVariants(t *testing.T) {
	repo := newMockRepository()
	store := newTestStore(repo, permissiveAccessControl())
	id := testID("agg-1")

	for i := 1; i <= 3; i++ {
		appendVersion(t, store, id, golphin.Version(i), fmt.Sprintf("v%d", i))
	}

	all, _ := LoadEventStream[testID, testEvent](context.Background(), store, id)
	if got := len(all.Versions()); got != 3 {
		t.Fatalf("load all versions = %d, want 3", got)
	}

	after, _ := LoadEventStreamAfterVersion[testID, testEvent](context.Background(), store, id, golphin.Version(1))
	if got := len(after.Versions()); got != 2 {
		t.Fatalf("after version 1 = %d versions, want 2", got)
	}
	if !after.Contains(golphin.Version(2)) || !after.Contains(golphin.Version(3)) {
		t.Fatal("after version 1 must contain versions 2 and 3")
	}

	upTo, _ := LoadEventStreamUpToVersion[testID, testEvent](context.Background(), store, id, golphin.Version(2))
	if got := len(upTo.Versions()); got != 2 {
		t.Fatalf("up to version 2 = %d versions, want 2", got)
	}

	r := golphin.NewVersionRange(golphin.Version(2), golphin.Version(3))
	rng, _ := LoadEventStreamRange[testID, testEvent](context.Background(), store, id, r)
	if got := len(rng.Versions()); got != 2 {
		t.Fatalf("range [2,3] = %d versions, want 2", got)
	}
}

func TestEventStoreMiddlewareWrapsAppend(t *testing.T) {
	repo := newMockRepository()
	store := newTestStore(repo, permissiveAccessControl())

	calls := 0
	store.middlewares = []EventStoreMiddleware{
		{AppendToStream: func(next AppendFunc) AppendFunc {
			return func(ctx context.Context, id EventStoreID, aggregateID golphin.AggregateID, raw RawEventStreamVersion) error {
				calls++
				return next(ctx, id, aggregateID, raw)
			}
		}},
	}

	appendVersion(t, store, testID("agg-1"), golphin.StartVersion, "a")
	if calls != 1 {
		t.Fatalf("decorator calls = %d, want 1", calls)
	}
	if repo.appendedCount() != 1 {
		t.Fatal("decorator must still delegate to next")
	}
}
