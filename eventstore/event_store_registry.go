package eventstore

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"

	"golang.org/x/sync/errgroup"

	"github.com/gustavogitzel/golphin"
)

// accessPolicy is the common policy surface shared by read/write/rewrite
// policies.
type accessPolicy interface {
	DependsOnPreviousResult() bool
	DependsOnFailureResult() bool
	AllowAccess(previous AccessOutcome, current *int64) bool
}

// accessModeView is the fold's view of an access mode (policy + allowFailure),
// abstracting over read/write/rewrite modes.
type accessModeView struct {
	policy       accessPolicy
	allowFailure bool
}

func readMode(ac EventStoreAccessControl) accessModeView {
	return accessModeView{policy: ac.Read.Policy, allowFailure: ac.Read.AllowFailure}
}

func writeMode(ac EventStoreAccessControl) accessModeView {
	return accessModeView{policy: ac.Write.Policy, allowFailure: ac.Write.AllowFailure}
}

// eventStreamResult is the outcome of consulting a store during a fold.
type eventStreamResult[ID golphin.AggregateID, E golphin.Event] struct {
	accessMode accessModeView
	eventStore *EventStore
	result     golphin.EventStream[ID, E]
	err        error
}

func (r eventStreamResult[ID, E]) getOrThrow() (golphin.EventStream[ID, E], error) {
	if r.err != nil && !r.accessMode.allowFailure {
		return golphin.EventStream[ID, E]{}, r.err
	}
	return r.result, nil
}

// rewriteJob is a pending copy-down append of a missing version to a
// lower-priority store.
type rewriteJob struct {
	allowFailure bool
	run          func() error
}

// eventStreamResults accumulates the loaded stream and pending rewrite jobs
// while folding over the stores of a registry.
type eventStreamResults[ID golphin.AggregateID, E golphin.Event] struct {
	aggregateID       ID
	startVersion      *golphin.Version
	endVersion        *golphin.Version
	loadedEventStream golphin.EventStream[ID, E]
	results           []eventStreamResult[ID, E]
	rewriteJobs       []rewriteJob
}

func newEventStreamResults[ID golphin.AggregateID, E golphin.Event](aggregateID ID, startVersion, endVersion *golphin.Version) *eventStreamResults[ID, E] {
	return &eventStreamResults[ID, E]{
		aggregateID:       aggregateID,
		startVersion:      startVersion,
		endVersion:        endVersion,
		loadedEventStream: golphin.NewEventStream[ID, E](aggregateID),
	}
}

func (r *eventStreamResults[ID, E]) latestVersion() *golphin.Version {
	versions := r.loadedEventStream.Versions()
	if len(versions) == 0 {
		return nil
	}
	v := versions[len(versions)-1].Version
	return &v
}

func (r *eventStreamResults[ID, E]) isMissing() bool {
	latest := r.latestVersion()
	if latest == nil {
		return true
	}
	start := golphin.StartVersion
	if r.startVersion != nil {
		start = *r.startVersion
	}
	end := *latest
	if r.endVersion != nil {
		end = *r.endVersion
	}
	for v := start; v <= end; v++ {
		if !r.loadedEventStream.Contains(v) {
			return true
		}
	}
	return false
}

func (r *eventStreamResults[ID, E]) lastResult() *eventStreamResult[ID, E] {
	if len(r.results) == 0 {
		return nil
	}
	return &r.results[len(r.results)-1]
}

// add records a new result and schedules copy-down rewrites of its missing
// versions to the already-consulted (lower-priority) stores.
func (r *eventStreamResults[ID, E]) add(ctx context.Context, newResult eventStreamResult[ID, E]) {
	if newResult.err != nil || newResult.result.TotalEvents() == 0 {
		r.results = append(r.results, newResult)
		return
	}
	newStream := newResult.result
	for i := range r.results {
		prev := &r.results[i]
		if prev.err != nil {
			continue
		}
		missing := missingVersions(newStream, prev.result)
		if len(missing) == 0 {
			continue
		}
		mode := prev.eventStore.accessControl.Read.Rewrite
		size := int64(len(missing))
		zero := int64(0)
		if !mode.Policy.AllowAccess(AccessOutcome{Consulted: true, Value: &size}, &zero) {
			continue
		}
		for _, esv := range missing {
			esv := esv
			r.rewriteJobs = append(r.rewriteJobs, rewriteJob{
				allowFailure: mode.AllowFailure,
				run: func() error {
					err := AppendToStream[ID, E](ctx, prev.eventStore, esv)
					var ce EventStoreConcurrencyError
					if errors.As(err, &ce) {
						return nil
					}
					return err
				},
			})
		}
		for _, esv := range missing {
			prev.result, _ = prev.result.Add(esv)
		}
	}
	for _, esv := range newStream.Versions() {
		if !r.loadedEventStream.Contains(esv.Version) {
			r.loadedEventStream, _ = r.loadedEventStream.Add(esv)
		}
	}
	r.results = append(r.results, newResult)
}

func (r *eventStreamResults[ID, E]) awaitRewrite() error {
	if len(r.rewriteJobs) == 0 {
		return nil
	}
	var g errgroup.Group
	var mu sync.Mutex
	var errs []error
	for _, job := range r.rewriteJobs {
		job := job
		g.Go(func() error {
			err := job.run()
			if err == nil || job.allowFailure {
				return nil
			}
			mu.Lock()
			errs = append(errs, err)
			mu.Unlock()
			return nil
		})
	}
	_ = g.Wait()
	if len(errs) > 0 {
		return errs[0]
	}
	return nil
}

func missingVersions[ID golphin.AggregateID, E golphin.Event](newStream, existing golphin.EventStream[ID, E]) []golphin.EventStreamVersion[ID, E] {
	var missing []golphin.EventStreamVersion[ID, E]
	for _, esv := range newStream.Versions() {
		if !existing.Contains(esv.Version) {
			missing = append(missing, esv)
		}
	}
	return missing
}

// EventStoreRegistry fans out stream operations across multiple event stores by
// priority, applying access policies.
type EventStoreRegistry struct {
	aggregateRegistry *golphin.AggregateRegistry
	eventStores       map[EventStoreID]*EventStore
	storesByAggregate map[string][]*EventStore
}

// EventStoreRegistryConfig configures an EventStoreRegistry.
type EventStoreRegistryConfig struct {
	AggregateRegistry *golphin.AggregateRegistry
	EventStores       []*EventStore
}

// NewEventStoreRegistry builds a validated registry. At least one event store
// and an aggregate registry are required; duplicate store ids are rejected.
func NewEventStoreRegistry(cfg EventStoreRegistryConfig) (*EventStoreRegistry, error) {
	if cfg.AggregateRegistry == nil {
		return nil, ErrAggregateRegistryRequired
	}
	if len(cfg.EventStores) == 0 {
		return nil, ErrEventStoreRegistryEmpty
	}

	stores := make([]*EventStore, len(cfg.EventStores))
	copy(stores, cfg.EventStores)
	slices.SortStableFunc(stores, func(a, b *EventStore) int { return cmp.Compare(a.Priority(), b.Priority()) })

	eventStores := make(map[EventStoreID]*EventStore, len(stores))
	storesByAggregate := make(map[string][]*EventStore)
	for _, store := range stores {
		if _, ok := eventStores[store.ID()]; ok {
			return nil, fmt.Errorf("duplicate event store id %q", store.ID())
		}
		eventStores[store.ID()] = store
		for aggregate := range store.SupportedAggregates() {
			storesByAggregate[aggregate] = append(storesByAggregate[aggregate], store)
		}
	}

	registry := &EventStoreRegistry{
		aggregateRegistry: cfg.AggregateRegistry,
		eventStores:       eventStores,
		storesByAggregate: storesByAggregate,
	}
	if err := registry.validateAccessControl(); err != nil {
		return nil, err
	}
	return registry, nil
}

// Get returns the event store with the given id.
func (r *EventStoreRegistry) Get(id EventStoreID) (*EventStore, error) {
	store, ok := r.eventStores[id]
	if !ok {
		return nil, EventStoreNotFoundError{ID: id}
	}
	return store, nil
}

// GetByAggregate returns the stores supporting the given aggregate, in priority
// order.
func (r *EventStoreRegistry) GetByAggregate(id golphin.AggregateID) []*EventStore {
	m := r.aggregateRegistry.FindByAggregateIDOrNil(id)
	if m == nil {
		return nil
	}
	return slices.Clone(r.storesByAggregate[m.Name])
}

func (r *EventStoreRegistry) storesFor(aggregateID golphin.AggregateID) ([]*EventStore, error) {
	metadata, err := r.aggregateRegistry.FindByAggregateID(aggregateID)
	if err != nil {
		return nil, err
	}
	return slices.Clone(r.storesByAggregate[metadata.Name]), nil
}

func (r *EventStoreRegistry) validateAccessControl() error {
	// read: first store of each aggregate must not depend on a previous result.
	for _, stores := range r.storesByAggregate {
		if len(stores) == 0 {
			continue
		}
		if err := r.checkNoPreviousDependency(readMode(stores[0].AccessControl()).policy, stores[0]); err != nil {
			return err
		}
		if err := r.checkNoPreviousDependency(writeMode(stores[0].AccessControl()).policy, stores[0]); err != nil {
			return err
		}
		// rewrite: last store must not depend on a previous result.
		last := stores[len(stores)-1]
		if err := r.checkNoPreviousDependency(last.AccessControl().Read.Rewrite.Policy, last); err != nil {
			return err
		}
	}
	// read/write failure dependency: a store that depends on failure must be
	// preceded by a store that allows failure.
	for _, stores := range r.storesByAggregate {
		if err := r.checkFailureDependency(stores, readMode); err != nil {
			return err
		}
		if err := r.checkFailureDependency(stores, writeMode); err != nil {
			return err
		}
	}
	return nil
}

func (r *EventStoreRegistry) checkNoPreviousDependency(policy accessPolicy, store *EventStore) error {
	if policy.DependsOnPreviousResult() {
		return fmt.Errorf("policy is not allowed for the event store %s", store.ID())
	}
	return nil
}

func (r *EventStoreRegistry) checkFailureDependency(stores []*EventStore, mode func(EventStoreAccessControl) accessModeView) error {
	for i := 1; i < len(stores); i++ {
		prev := mode(stores[i-1].AccessControl())
		curr := mode(stores[i].AccessControl())
		if curr.policy.DependsOnFailureResult() && !prev.allowFailure {
			return fmt.Errorf("event store %s has a policy that depends on failure but the previous event store %s does not allow failure", stores[i].ID(), stores[i-1].ID())
		}
	}
	return nil
}

// RegistryFindLatestVersion returns the latest version across the stores
// supporting the aggregate, in priority order.
func RegistryFindLatestVersion(ctx context.Context, registry *EventStoreRegistry, aggregateID golphin.AggregateID) (golphin.Version, error) {
	stores, err := registry.storesFor(aggregateID)
	if err != nil {
		return 0, err
	}
	var results []eventStreamVersionResult
	for _, store := range stores {
		prev := lastVersionResult(results)
		if prev != nil && prev.err != nil && !prev.accessMode.allowFailure {
			break
		}
		mode := readMode(store.AccessControl())
		if !mode.policy.AllowAccess(versionOutcome(prev), nil) {
			continue
		}
		version, err := FindLatestVersion(ctx, store, aggregateID)
		results = append(results, eventStreamVersionResult{
			accessMode: mode,
			eventStore: store,
			version:    version,
			err:        err,
		})
	}
	if len(results) == 0 {
		return 0, EventStoreMismatchError{StreamID: mustKey(registry, aggregateID)}
	}
	return maxVersion(results)
}

// eventStreamVersionResult is the outcome of find-latest-version for a store.
type eventStreamVersionResult struct {
	accessMode accessModeView
	eventStore *EventStore
	version    golphin.Version
	err        error
}

func lastVersionResult(results []eventStreamVersionResult) *eventStreamVersionResult {
	if len(results) == 0 {
		return nil
	}
	return &results[len(results)-1]
}

func versionOutcome(prev *eventStreamVersionResult) AccessOutcome {
	if prev == nil {
		return AccessOutcome{}
	}
	if prev.err != nil {
		return AccessOutcome{Consulted: true, Err: prev.err}
	}
	if prev.version <= golphin.MinVersion {
		return AccessOutcome{Consulted: true}
	}
	v := prev.version.ToInt64()
	return AccessOutcome{Consulted: true, Value: &v}
}

func maxVersion(results []eventStreamVersionResult) (golphin.Version, error) {
	var best = golphin.MinVersion
	for _, r := range results {
		version, err := r.getOrThrow()
		if err != nil {
			return 0, err
		}
		if version == nil {
			continue
		}
		if *version > best {
			best = *version
		}
	}
	return best, nil
}

func (r eventStreamVersionResult) getOrThrow() (*golphin.Version, error) {
	if r.err != nil && !r.accessMode.allowFailure {
		return nil, r.err
	}
	if r.version <= golphin.MinVersion {
		return nil, nil
	}
	v := r.version
	return &v, nil
}

func mustKey(registry *EventStoreRegistry, aggregateID golphin.AggregateID) golphin.AggregateKey {
	metadata, _ := registry.aggregateRegistry.FindByAggregateID(aggregateID)
	key, _ := metadata.KeyOf(aggregateID)
	return key
}

// RegistryAppendToStream appends the stream version to every store that allows
// it, in priority order.
func RegistryAppendToStream[ID golphin.AggregateID, E golphin.Event](ctx context.Context, registry *EventStoreRegistry, esv golphin.EventStreamVersion[ID, E]) error {
	if len(esv.Events) == 0 {
		return nil
	}
	stores, err := registry.storesFor(esv.AggregateID)
	if err != nil {
		return err
	}
	_, err = foldEventStream(ctx, registry, esv.AggregateID, writeMode, nil, nil, func(ctx context.Context, store *EventStore) (golphin.EventStream[ID, E], error) {
		return golphin.NewEventStream[ID, E](esv.AggregateID), AppendToStream[ID, E](ctx, store, esv)
	}, stores)
	return err
}

// RegistryLoadEventStream loads the full stream across the stores, in priority
// order.
func RegistryLoadEventStream[ID golphin.AggregateID, E golphin.Event](ctx context.Context, registry *EventStoreRegistry, aggregateID ID) (golphin.EventStream[ID, E], error) {
	stores, err := registry.storesFor(aggregateID)
	if err != nil {
		return golphin.EventStream[ID, E]{}, err
	}
	return foldEventStream(ctx, registry, aggregateID, readMode, nil, nil, func(ctx context.Context, store *EventStore) (golphin.EventStream[ID, E], error) {
		return LoadEventStream[ID, E](ctx, store, aggregateID)
	}, stores)
}

// RegistryLoadEventStreamAfterVersion loads the stream versions after the given
// version.
func RegistryLoadEventStreamAfterVersion[ID golphin.AggregateID, E golphin.Event](ctx context.Context, registry *EventStoreRegistry, aggregateID ID, version golphin.Version) (golphin.EventStream[ID, E], error) {
	stores, err := registry.storesFor(aggregateID)
	if err != nil {
		return golphin.EventStream[ID, E]{}, err
	}
	start := version.Inc()
	return foldEventStream(ctx, registry, aggregateID, readMode, &start, nil, func(ctx context.Context, store *EventStore) (golphin.EventStream[ID, E], error) {
		return LoadEventStreamAfterVersion[ID, E](ctx, store, aggregateID, version)
	}, stores)
}

// RegistryLoadEventStreamUpToVersion loads the stream versions up to the given
// version.
func RegistryLoadEventStreamUpToVersion[ID golphin.AggregateID, E golphin.Event](ctx context.Context, registry *EventStoreRegistry, aggregateID ID, version golphin.Version) (golphin.EventStream[ID, E], error) {
	stores, err := registry.storesFor(aggregateID)
	if err != nil {
		return golphin.EventStream[ID, E]{}, err
	}
	return foldEventStream(ctx, registry, aggregateID, readMode, nil, &version, func(ctx context.Context, store *EventStore) (golphin.EventStream[ID, E], error) {
		return LoadEventStreamUpToVersion[ID, E](ctx, store, aggregateID, version)
	}, stores)
}

// RegistryLoadEventStreamRange loads the stream versions in the given range.
func RegistryLoadEventStreamRange[ID golphin.AggregateID, E golphin.Event](ctx context.Context, registry *EventStoreRegistry, aggregateID ID, r golphin.VersionRange) (golphin.EventStream[ID, E], error) {
	stores, err := registry.storesFor(aggregateID)
	if err != nil {
		return golphin.EventStream[ID, E]{}, err
	}
	start := r.Start()
	end := r.End()
	return foldEventStream(ctx, registry, aggregateID, readMode, &start, &end, func(ctx context.Context, store *EventStore) (golphin.EventStream[ID, E], error) {
		return LoadEventStreamRange[ID, E](ctx, store, aggregateID, r)
	}, stores)
}

// foldEventStream folds over the stores in priority order, chaining results and
// scheduling copy-down rewrites.
func foldEventStream[ID golphin.AggregateID, E golphin.Event](
	ctx context.Context,
	registry *EventStoreRegistry,
	aggregateID ID,
	modeSelector func(EventStoreAccessControl) accessModeView,
	startVersion, endVersion *golphin.Version,
	f func(ctx context.Context, store *EventStore) (golphin.EventStream[ID, E], error),
	stores []*EventStore,
) (golphin.EventStream[ID, E], error) {
	acc := newEventStreamResults[ID, E](aggregateID, startVersion, endVersion)

	for _, store := range stores {
		if !acc.isMissing() && endVersion != nil {
			break
		}
		prev := acc.lastResult()
		if prev != nil && prev.err != nil && !prev.accessMode.allowFailure {
			break
		}
		mode := modeSelector(store.AccessControl())
		if !mode.policy.AllowAccess(foldOutcome(prev, acc), nil) {
			continue
		}
		var stream golphin.EventStream[ID, E]
		var err error
		if acc.isMissing() || acc.latestVersion() == nil {
			stream, err = f(ctx, store)
		} else {
			stream, err = LoadEventStreamAfterVersion[ID, E](ctx, store, aggregateID, *acc.latestVersion())
		}
		acc.add(ctx, eventStreamResult[ID, E]{accessMode: mode, eventStore: store, result: stream, err: err})
	}

	if len(acc.results) == 0 {
		return golphin.EventStream[ID, E]{}, EventStoreMismatchError{StreamID: mustKey(registry, aggregateID)}
	}
	if err := acc.awaitRewrite(); err != nil {
		return golphin.EventStream[ID, E]{}, err
	}
	last := acc.results[len(acc.results)-1]
	if _, err := last.getOrThrow(); err != nil {
		return golphin.EventStream[ID, E]{}, err
	}
	return acc.loadedEventStream, nil
}

func foldOutcome[ID golphin.AggregateID, E golphin.Event](prev *eventStreamResult[ID, E], acc *eventStreamResults[ID, E]) AccessOutcome {
	if prev == nil {
		return AccessOutcome{}
	}
	if prev.err != nil {
		return AccessOutcome{Consulted: true, Err: prev.err}
	}
	if acc.isMissing() {
		return AccessOutcome{Consulted: true}
	}
	zero := int64(0)
	return AccessOutcome{Consulted: true, Value: &zero}
}
