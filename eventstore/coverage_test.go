package eventstore

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/gustavogitzel/golphin"
)

func TestRemainingErrorMessages(t *testing.T) {
	cases := []struct {
		err  error
		want string
	}{
		{EventStoreMaxEventStreamSizeExceededError{ID: "s1", StreamID: key(), Version: 5, MaxEventStreamSize: 3}, "event stream test:agg-1 with version 5 cannot be appended as it has reached the maximum allowed size of 3 configured for the event store s1"},
		{EventStoreMaxEventStreamVersionSizeExceededError{ID: "s1", StreamID: key(), Version: 1, EventStreamVersionSize: 3, MaxEventStreamVersionSize: 2}, "event stream test:agg-1 with version 1 cannot be appended because it contains 3 events, exceeding the maximum allowed size of 2 configured for the event store s1"},
		{EventStoreMaxEventStreamVersionSizeInBytesExceededError{ID: "s1", StreamID: key(), Version: 1, EventStreamVersionSizeInBytes: 10, MaxEventStreamVersionSizeInBytes: 5}, "event stream test:agg-1 with version 1 cannot be appended because it contains 10 bytes, exceeding the maximum allowed size of 5 configured for the event store s1"},
		{EventStoreSerializerError{StreamID: key()}, "failed to serialize event stream test:agg-1"},
		{EventStoreDeserializerError{StreamID: key(), Schema: "s"}, "failed to deserialize event stream test:agg-1 with schema s"},
	}
	for _, c := range cases {
		if got := c.err.Error(); got != c.want {
			t.Fatalf("Error() = %q, want %q", got, c.want)
		}
	}
}

func TestPolicyString(t *testing.T) {
	cases := []struct {
		got  fmt.Stringer
		want string
	}{
		{EventStoreReadAccessPolicyNever, "NEVER"},
		{EventStoreReadAccessPolicyAlways, "ALWAYS"},
		{EventStoreReadAccessPolicyMissing, "MISSING"},
		{EventStoreReadAccessPolicyFail, "FAIL"},
		{EventStoreReadAccessPolicyMissingOrFail, "MISSING_OR_FAIL"},
		{EventStoreWriteAccessPolicyNever, "NEVER"},
		{EventStoreWriteAccessPolicyAlways, "ALWAYS"},
		{EventStoreWriteAccessPolicyFail, "FAIL"},
		{EventStoreRewriteAccessPolicyNever, "NEVER"},
		{EventStoreRewriteAccessPolicyMissing, "MISSING"},
	}
	for _, c := range cases {
		if got := c.got.String(); got != c.want {
			t.Fatalf("%T String() = %q, want %q", c.got, got, c.want)
		}
	}
}

func TestEventStoreMaxEventStreamSizeExceeded(t *testing.T) {
	repo := newMockRepository()
	ac := permissiveAccessControl()
	ac.Write.Constraints = EventStoreWriteConstraints{MaxEventStreamSize: 1, MaxEventStreamVersionSize: 100, MaxEventStreamVersionSizeInBytes: 100000}
	store := newTestStore(repo, ac)

	esv := golphin.EventStreamVersion[testID, testEvent]{
		AggregateID: testID("agg-1"),
		Version:     golphin.Version(2),
		Events:      []testEvent{newTestEvent(testID("agg-1"), "a")},
	}
	err := AppendToStream(context.Background(), store, esv)
	var e EventStoreMaxEventStreamSizeExceededError
	if !errors.As(err, &e) {
		t.Fatalf("err = %v, want MaxEventStreamSizeExceededError", err)
	}
}

func TestEventStoreMaxEventStreamVersionSizeExceeded(t *testing.T) {
	repo := newMockRepository()
	ac := permissiveAccessControl()
	ac.Write.Constraints = EventStoreWriteConstraints{MaxEventStreamSize: 100, MaxEventStreamVersionSize: 1, MaxEventStreamVersionSizeInBytes: 100000}
	store := newTestStore(repo, ac)

	esv := golphin.EventStreamVersion[testID, testEvent]{
		AggregateID: testID("agg-1"),
		Version:     golphin.StartVersion,
		Events:      []testEvent{newTestEvent(testID("agg-1"), "a"), newTestEvent(testID("agg-1"), "b")},
	}
	err := AppendToStream(context.Background(), store, esv)
	var e EventStoreMaxEventStreamVersionSizeExceededError
	if !errors.As(err, &e) {
		t.Fatalf("err = %v, want MaxEventStreamVersionSizeExceededError", err)
	}
}

func TestEventStoreMaxEventStreamVersionSizeInBytesExceeded(t *testing.T) {
	repo := newMockRepository()
	ac := permissiveAccessControl()
	ac.Write.Constraints = EventStoreWriteConstraints{MaxEventStreamSize: 100, MaxEventStreamVersionSize: 100, MaxEventStreamVersionSizeInBytes: 1}
	store := newTestStore(repo, ac)

	esv := golphin.EventStreamVersion[testID, testEvent]{
		AggregateID: testID("agg-1"),
		Version:     golphin.StartVersion,
		Events:      []testEvent{newTestEvent(testID("agg-1"), "a")},
	}
	err := AppendToStream(context.Background(), store, esv)
	var e EventStoreMaxEventStreamVersionSizeInBytesExceededError
	if !errors.As(err, &e) {
		t.Fatalf("err = %v, want MaxEventStreamVersionSizeInBytesExceededError", err)
	}
}

func TestEventStoreWriteAccessDenied(t *testing.T) {
	repo := newMockRepository()
	ac := permissiveAccessControl()
	ac.Write.Policy = EventStoreWriteAccessPolicyNever
	ac.Read.Rewrite.Policy = EventStoreRewriteAccessPolicyNever
	store := newTestStore(repo, ac)

	esv := golphin.EventStreamVersion[testID, testEvent]{
		AggregateID: testID("agg-1"),
		Version:     golphin.StartVersion,
		Events:      []testEvent{newTestEvent(testID("agg-1"), "a")},
	}
	err := AppendToStream(context.Background(), store, esv)
	var e EventStoreWriteAccessControlError
	if !errors.As(err, &e) {
		t.Fatalf("err = %v, want WriteAccessControlError", err)
	}
}

func TestEventStoreReadAccessDenied(t *testing.T) {
	repo := newMockRepository()
	ac := permissiveAccessControl()
	ac.Read.Policy = EventStoreReadAccessPolicyNever
	store := newTestStore(repo, ac)

	_, err := LoadEventStream[testID, testEvent](context.Background(), store, testID("agg-1"))
	var e EventStoreReadAccessControlError
	if !errors.As(err, &e) {
		t.Fatalf("err = %v, want ReadAccessControlError", err)
	}
}

func TestAwaitRewriteFailure(t *testing.T) {
	boom := errors.New("boom")
	r := &eventStreamResults[testID, testEvent]{
		rewriteJobs: []rewriteJob{{allowFailure: false, run: func() error { return boom }}},
	}
	if got := r.awaitRewrite(); !errors.Is(got, boom) {
		t.Fatalf("awaitRewrite = %v, want %v", got, boom)
	}
}

func TestAwaitRewriteAllowFailure(t *testing.T) {
	r := &eventStreamResults[testID, testEvent]{
		rewriteJobs: []rewriteJob{{allowFailure: true, run: func() error { return errors.New("boom") }}},
	}
	if got := r.awaitRewrite(); got != nil {
		t.Fatalf("awaitRewrite = %v, want nil (swallowed)", got)
	}
}

func TestRegistryLoadVariants(t *testing.T) {
	registry := newTestRegistry()
	repo := newMockRepository()
	store := buildRegistryStore("s1", 0, repo, readAccessControl(EventStoreReadAccessPolicyAlways, EventStoreRewriteAccessPolicyNever, EventStoreWriteAccessPolicyAlways), registry)
	reg, _ := NewEventStoreRegistry(EventStoreRegistryConfig{AggregateRegistry: registry, EventStores: []*EventStore{store}})

	id := testID("agg-1")
	for i := 1; i <= 3; i++ {
		appendVersion(t, store, id, golphin.Version(i), fmt.Sprintf("v%d", i))
	}

	after, err := RegistryLoadEventStreamAfterVersion[testID, testEvent](context.Background(), reg, id, golphin.Version(1))
	if err != nil {
		t.Fatalf("after error: %v", err)
	}
	if got := len(after.Versions()); got != 2 {
		t.Fatalf("after versions = %d, want 2", got)
	}

	upTo, err := RegistryLoadEventStreamUpToVersion[testID, testEvent](context.Background(), reg, id, golphin.Version(2))
	if err != nil {
		t.Fatalf("upTo error: %v", err)
	}
	if got := len(upTo.Versions()); got != 2 {
		t.Fatalf("upTo versions = %d, want 2", got)
	}

	rng, err := RegistryLoadEventStreamRange[testID, testEvent](context.Background(), reg, id, golphin.NewVersionRange(golphin.Version(2), golphin.Version(3)))
	if err != nil {
		t.Fatalf("range error: %v", err)
	}
	if got := len(rng.Versions()); got != 2 {
		t.Fatalf("range versions = %d, want 2", got)
	}
}

func TestRegistryMismatch(t *testing.T) {
	registry := newRegistryWith("test", "order")
	store := buildRegistryStore("s1", 0, newMockRepository(), permissiveAccessControl(), registry)
	reg, _ := NewEventStoreRegistry(EventStoreRegistryConfig{AggregateRegistry: registry, EventStores: []*EventStore{store}})

	_, err := RegistryLoadEventStream[orderID, testEvent](context.Background(), reg, orderID("o-1"))
	var me EventStoreMismatchError
	if !errors.As(err, &me) {
		t.Fatalf("err = %v, want MismatchError", err)
	}
}

func TestRegistryAccessControlValidation(t *testing.T) {
	registry := newTestRegistry()
	// first store with read MISSING depends on previous result → invalid.
	store := buildRegistryStore("s1", 0, newMockRepository(), readAccessControl(EventStoreReadAccessPolicyMissing, EventStoreRewriteAccessPolicyNever, EventStoreWriteAccessPolicyAlways), registry)
	if _, err := NewEventStoreRegistry(EventStoreRegistryConfig{AggregateRegistry: registry, EventStores: []*EventStore{store}}); err == nil {
		t.Fatal("first store with read MISSING must fail validation")
	}
}

func TestRegistryFailureDependencyValidation(t *testing.T) {
	registry := newTestRegistry()
	a := buildRegistryStore("a", 0, newMockRepository(), readAccessControl(EventStoreReadAccessPolicyAlways, EventStoreRewriteAccessPolicyNever, EventStoreWriteAccessPolicyAlways), registry)
	b := buildRegistryStore("b", 1, newMockRepository(), readAccessControl(EventStoreReadAccessPolicyMissingOrFail, EventStoreRewriteAccessPolicyNever, EventStoreWriteAccessPolicyAlways), registry)
	if _, err := NewEventStoreRegistry(EventStoreRegistryConfig{AggregateRegistry: registry, EventStores: []*EventStore{a, b}}); err == nil {
		t.Fatal("store with failure-dependent policy after non-allow-failure store must fail")
	}
}

func TestEventStoreLoadUnknownAggregate(t *testing.T) {
	store := newTestStore(newMockRepository(), permissiveAccessControl())
	_, err := LoadEventStream[orderID, testEvent](context.Background(), store, orderID("o-1"))
	var nf golphin.AggregateMetadataNotFoundError
	if !errors.As(err, &nf) {
		t.Fatalf("err = %v, want AggregateMetadataNotFoundError", err)
	}
}

func TestEventStoreFindLatestUnknownAggregate(t *testing.T) {
	store := newTestStore(newMockRepository(), permissiveAccessControl())
	_, err := FindLatestVersion(context.Background(), store, orderID("o-1"))
	var nf golphin.AggregateMetadataNotFoundError
	if !errors.As(err, &nf) {
		t.Fatalf("err = %v, want AggregateMetadataNotFoundError", err)
	}
}

func TestEventStreamResultsIsMissing(t *testing.T) {
	id := testID("agg-1")
	r := newEventStreamResults[testID, testEvent](id, nil, nil)
	if !r.isMissing() {
		t.Fatal("empty stream must be missing")
	}

	esv1 := golphin.EventStreamVersion[testID, testEvent]{AggregateID: id, Version: golphin.StartVersion, Events: []testEvent{newTestEvent(id, "a")}}
	r.loadedEventStream, _ = r.loadedEventStream.Add(esv1)
	if r.isMissing() {
		t.Fatal("contiguous stream from StartVersion must not be missing")
	}

	esv3 := golphin.EventStreamVersion[testID, testEvent]{AggregateID: id, Version: golphin.Version(3), Events: []testEvent{newTestEvent(id, "c")}}
	r.loadedEventStream, _ = r.loadedEventStream.Add(esv3)
	if !r.isMissing() {
		t.Fatal("gap at version 2 must be missing")
	}

	start := golphin.Version(2)
	r2 := newEventStreamResults[testID, testEvent](id, &start, nil)
	esv2 := golphin.EventStreamVersion[testID, testEvent]{AggregateID: id, Version: golphin.Version(2), Events: []testEvent{newTestEvent(id, "b")}}
	r2.loadedEventStream, _ = r2.loadedEventStream.Add(esv2)
	if r2.isMissing() {
		t.Fatal("startVersion 2 with version 2 present must not be missing")
	}
}

func TestFoldOutcome(t *testing.T) {
	id := testID("agg-1")
	acc := newEventStreamResults[testID, testEvent](id, nil, nil)
	acc.loadedEventStream, _ = acc.loadedEventStream.Add(golphin.EventStreamVersion[testID, testEvent]{AggregateID: id, Version: golphin.StartVersion})

	prev := &eventStreamResult[testID, testEvent]{}
	out := foldOutcome(prev, acc)
	if !out.Consulted || out.Value == nil || *out.Value != 0 {
		t.Fatalf("foldOutcome = %+v, want consulted with value 0", out)
	}
}

func TestVersionOutcomeFailed(t *testing.T) {
	out := versionOutcome(&eventStreamVersionResult{err: errors.New("boom")})
	if !out.Consulted || out.Err == nil {
		t.Fatalf("versionOutcome = %+v, want consulted with error", out)
	}
}

func TestVersionResultGetOrThrow(t *testing.T) {
	r := eventStreamVersionResult{accessMode: accessModeView{allowFailure: true}, err: errors.New("boom")}
	v, err := r.getOrThrow()
	if err != nil || v != nil {
		t.Fatalf("getOrThrow = %v, %v; want nil, nil (allowFailure)", v, err)
	}

	r2 := eventStreamVersionResult{accessMode: accessModeView{allowFailure: false}, err: errors.New("boom")}
	if _, err := r2.getOrThrow(); err == nil {
		t.Fatal("getOrThrow with allowFailure=false must propagate error")
	}
}

func TestEventStoreLoadMiddlewareWraps(t *testing.T) {
	repo := newMockRepository()
	store := newTestStore(repo, permissiveAccessControl())
	id := testID("agg-1")
	appendVersion(t, store, id, golphin.StartVersion, "a")

	calls := 0
	store.middlewares = []EventStoreMiddleware{
		{LoadEventStream: func(next LoadFunc) LoadFunc {
			return func(ctx context.Context, id EventStoreID, aggregateID golphin.AggregateID) ([]RawEventStreamVersion, error) {
				calls++
				return next(ctx, id, aggregateID)
			}
		}},
	}
	if _, err := LoadEventStream[testID, testEvent](context.Background(), store, id); err != nil {
		t.Fatalf("LoadEventStream error: %v", err)
	}
	if calls != 1 {
		t.Fatalf("load decorator calls = %d, want 1", calls)
	}
}

func TestEventStoreFindLatestMiddlewareWraps(t *testing.T) {
	repo := newMockRepository()
	store := newTestStore(repo, permissiveAccessControl())
	id := testID("agg-1")
	appendVersion(t, store, id, golphin.StartVersion, "a")

	calls := 0
	store.middlewares = []EventStoreMiddleware{
		{FindLatestVersion: func(next FindLatestFunc) FindLatestFunc {
			return func(ctx context.Context, id EventStoreID, aggregateID golphin.AggregateID) (golphin.Version, error) {
				calls++
				return next(ctx, id, aggregateID)
			}
		}},
	}
	if _, err := FindLatestVersion(context.Background(), store, id); err != nil {
		t.Fatalf("FindLatestVersion error: %v", err)
	}
	if calls != 1 {
		t.Fatalf("findLatest decorator calls = %d, want 1", calls)
	}
}

func TestRegistryLoadChainsStores(t *testing.T) {
	registry := newTestRegistry()
	repoA := newMockRepository()
	repoB := newMockRepository()
	a := buildRegistryStore("a", 0, repoA, readAccessControl(EventStoreReadAccessPolicyAlways, EventStoreRewriteAccessPolicyNever, EventStoreWriteAccessPolicyAlways), registry)
	b := buildRegistryStore("b", 1, repoB, readAccessControl(EventStoreReadAccessPolicyAlways, EventStoreRewriteAccessPolicyNever, EventStoreWriteAccessPolicyAlways), registry)
	reg, _ := NewEventStoreRegistry(EventStoreRegistryConfig{AggregateRegistry: registry, EventStores: []*EventStore{a, b}})

	id := testID("agg-1")
	appendVersion(t, a, id, golphin.StartVersion, "a")
	appendVersion(t, b, id, golphin.StartVersion.Inc(), "b")

	stream, err := RegistryLoadEventStream[testID, testEvent](context.Background(), reg, id)
	if err != nil {
		t.Fatalf("RegistryLoadEventStream error: %v", err)
	}
	if got := len(stream.Versions()); got != 2 {
		t.Fatalf("chained load versions = %d, want 2", got)
	}
}

func TestRegistryFindLatestUnknownAggregate(t *testing.T) {
	registry := newTestRegistry()
	store := buildRegistryStore("s1", 0, newMockRepository(), permissiveAccessControl(), registry)
	reg, _ := NewEventStoreRegistry(EventStoreRegistryConfig{AggregateRegistry: registry, EventStores: []*EventStore{store}})

	_, err := RegistryFindLatestVersion(context.Background(), reg, orderID("o-1"))
	var nf golphin.AggregateMetadataNotFoundError
	if !errors.As(err, &nf) {
		t.Fatalf("err = %v, want AggregateMetadataNotFoundError", err)
	}
}

func TestRegistryAppendEmpty(t *testing.T) {
	registry := newTestRegistry()
	store := buildRegistryStore("s1", 0, newMockRepository(), permissiveAccessControl(), registry)
	reg, _ := NewEventStoreRegistry(EventStoreRegistryConfig{AggregateRegistry: registry, EventStores: []*EventStore{store}})

	esv := golphin.EventStreamVersion[testID, testEvent]{AggregateID: testID("agg-1"), Version: golphin.StartVersion}
	if err := RegistryAppendToStream(context.Background(), reg, esv); err != nil {
		t.Fatalf("RegistryAppendToStream empty error: %v", err)
	}
}

func TestMaxVersionError(t *testing.T) {
	results := []eventStreamVersionResult{
		{accessMode: accessModeView{allowFailure: false}, err: errors.New("boom")},
	}
	if _, err := maxVersion(results); err == nil {
		t.Fatal("maxVersion must propagate error")
	}
}
