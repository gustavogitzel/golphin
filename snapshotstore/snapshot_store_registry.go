package snapshotstore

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

func readMode(ac SnapshotStoreAccessControl) accessModeView {
	return accessModeView{policy: ac.Read.Policy, allowFailure: ac.Read.AllowFailure}
}

func writeMode(ac SnapshotStoreAccessControl) accessModeView {
	return accessModeView{policy: ac.Write.Policy, allowFailure: ac.Write.AllowFailure}
}

// snapshotResult is the outcome of consulting a store during a fold.
type snapshotResult[ID golphin.AggregateID, A golphin.AggregateRoot[ID]] struct {
	accessMode accessModeView
	store      *SnapshotStore
	snapshot   *golphin.AggregateSnapshot[ID, A]
	err        error
}

func (r snapshotResult[ID, A]) getOrThrow() (*golphin.AggregateSnapshot[ID, A], error) {
	if r.err != nil && !r.accessMode.allowFailure {
		return nil, r.err
	}
	return r.snapshot, nil
}

// rewriteJob is a pending copy-up save of a snapshot to a higher-priority store.
type rewriteJob struct {
	allowFailure bool
	run          func() error
}

// snapshotResults accumulates the latest snapshot and pending rewrite jobs while
// folding over the stores of a registry.
type snapshotResults[ID golphin.AggregateID, A golphin.AggregateRoot[ID]] struct {
	latestSnapshot *golphin.AggregateSnapshot[ID, A]
	results        []snapshotResult[ID, A]
	rewriteJobs    []rewriteJob
}

func (r *snapshotResults[ID, A]) lastResult() *snapshotResult[ID, A] {
	if len(r.results) == 0 {
		return nil
	}
	return &r.results[len(r.results)-1]
}

// add records a new result and schedules copy-up rewrites of its snapshot to the
// already-consulted (higher-priority) stores.
func (r *snapshotResults[ID, A]) add(ctx context.Context, newResult snapshotResult[ID, A]) {
	if newResult.err != nil || newResult.snapshot == nil {
		r.results = append(r.results, newResult)
		return
	}
	newSnapshot := newResult.snapshot
	if r.latestSnapshot == nil || newSnapshot.Version > r.latestSnapshot.Version {
		r.latestSnapshot = newSnapshot
	}
	for i := range r.results {
		prev := &r.results[i]
		if prev.err != nil {
			continue
		}
		if !allowRewrite(prev, newResult) {
			continue
		}
		prev.snapshot = newSnapshot
		store := prev.store
		snap := *newSnapshot
		allowFailure := prev.store.accessControl.Read.Rewrite.AllowFailure
		r.rewriteJobs = append(r.rewriteJobs, rewriteJob{
			allowFailure: allowFailure,
			run: func() error {
				err := SaveSnapshot[ID, A](ctx, store, snap)
				var ce SnapshotStoreConcurrencyError
				if errors.As(err, &ce) {
					return nil
				}
				return err
			},
		})
	}
	r.results = append(r.results, newResult)
}

// allowRewrite reports whether the higher-priority store prev should receive the
// snapshot found by the lower-priority store newResult (rewrite MISSING).
func allowRewrite[ID golphin.AggregateID, A golphin.AggregateRoot[ID]](prev *snapshotResult[ID, A], newResult snapshotResult[ID, A]) bool {
	mode := prev.store.accessControl.Read.Rewrite
	prevVersion := int64(0)
	if prev.snapshot != nil {
		prevVersion = prev.snapshot.Version.ToInt64()
	}
	newVersion := newResult.snapshot.Version.ToInt64()
	return mode.Policy.AllowAccess(AccessOutcome{Consulted: true, Value: &newVersion}, &prevVersion)
}

func (r *snapshotResults[ID, A]) awaitRewrite() error {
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

func outcomeOf[ID golphin.AggregateID, A golphin.AggregateRoot[ID]](prev *snapshotResult[ID, A]) AccessOutcome {
	if prev == nil {
		return AccessOutcome{}
	}
	if prev.err != nil {
		return AccessOutcome{Consulted: true, Err: prev.err}
	}
	if prev.snapshot == nil {
		return AccessOutcome{Consulted: true}
	}
	v := prev.snapshot.Version.ToInt64()
	return AccessOutcome{Consulted: true, Value: &v}
}

// SnapshotStoreRegistry fans out snapshot operations across multiple snapshot
// stores by priority, applying access policies.
type SnapshotStoreRegistry struct {
	aggregateRegistry *golphin.AggregateRegistry
	snapshotStores    map[SnapshotStoreID]*SnapshotStore
	storesByAggregate map[string][]*SnapshotStore
}

// SnapshotStoreRegistryConfig configures a SnapshotStoreRegistry.
type SnapshotStoreRegistryConfig struct {
	AggregateRegistry *golphin.AggregateRegistry
	SnapshotStores    []*SnapshotStore
}

// NewSnapshotStoreRegistry builds a validated registry. At least one snapshot
// store and an aggregate registry are required; duplicate store ids are
// rejected.
func NewSnapshotStoreRegistry(cfg SnapshotStoreRegistryConfig) (*SnapshotStoreRegistry, error) {
	if cfg.AggregateRegistry == nil {
		return nil, ErrAggregateRegistryRequired
	}
	if len(cfg.SnapshotStores) == 0 {
		return nil, ErrSnapshotStoreRegistryEmpty
	}

	stores := make([]*SnapshotStore, len(cfg.SnapshotStores))
	copy(stores, cfg.SnapshotStores)
	slices.SortStableFunc(stores, func(a, b *SnapshotStore) int { return cmp.Compare(a.Priority(), b.Priority()) })

	snapshotStores := make(map[SnapshotStoreID]*SnapshotStore, len(stores))
	storesByAggregate := make(map[string][]*SnapshotStore)
	for _, store := range stores {
		if _, ok := snapshotStores[store.ID()]; ok {
			return nil, fmt.Errorf("duplicate snapshot store id %q", store.ID())
		}
		snapshotStores[store.ID()] = store
		for aggregate := range store.SupportedAggregates() {
			storesByAggregate[aggregate] = append(storesByAggregate[aggregate], store)
		}
	}

	registry := &SnapshotStoreRegistry{
		aggregateRegistry: cfg.AggregateRegistry,
		snapshotStores:    snapshotStores,
		storesByAggregate: storesByAggregate,
	}
	if err := registry.validateAccessControl(); err != nil {
		return nil, err
	}
	return registry, nil
}

// Get returns the snapshot store with the given id.
func (r *SnapshotStoreRegistry) Get(id SnapshotStoreID) (*SnapshotStore, error) {
	store, ok := r.snapshotStores[id]
	if !ok {
		return nil, SnapshotStoreNotFoundError{ID: id}
	}
	return store, nil
}

// GetByAggregate returns the stores supporting the given aggregate, in priority
// order.
func (r *SnapshotStoreRegistry) GetByAggregate(id golphin.AggregateID) []*SnapshotStore {
	m := r.aggregateRegistry.FindByAggregateIDOrNil(id)
	if m == nil {
		return nil
	}
	return slices.Clone(r.storesByAggregate[m.Name])
}

func (r *SnapshotStoreRegistry) storesFor(aggregateID golphin.AggregateID) ([]*SnapshotStore, error) {
	metadata, err := r.aggregateRegistry.FindByAggregateID(aggregateID)
	if err != nil {
		return nil, err
	}
	return slices.Clone(r.storesByAggregate[metadata.Name]), nil
}

func (r *SnapshotStoreRegistry) validateAccessControl() error {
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
		last := stores[len(stores)-1]
		if err := r.checkNoPreviousDependency(last.AccessControl().Read.Rewrite.Policy, last); err != nil {
			return err
		}
	}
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

func (r *SnapshotStoreRegistry) checkNoPreviousDependency(policy accessPolicy, store *SnapshotStore) error {
	if policy.DependsOnPreviousResult() {
		return fmt.Errorf("policy is not allowed for the snapshot store %s", store.ID())
	}
	return nil
}

func (r *SnapshotStoreRegistry) checkFailureDependency(stores []*SnapshotStore, mode func(SnapshotStoreAccessControl) accessModeView) error {
	for i := 1; i < len(stores); i++ {
		prev := mode(stores[i-1].AccessControl())
		curr := mode(stores[i].AccessControl())
		if curr.policy.DependsOnFailureResult() && !prev.allowFailure {
			return fmt.Errorf("snapshot store %s has a policy that depends on failure but the previous snapshot store %s does not allow failure", stores[i].ID(), stores[i-1].ID())
		}
	}
	return nil
}

// RegistryFindLatestVersion returns the latest snapshot version across the
// stores supporting the aggregate, in priority order.
func RegistryFindLatestVersion(ctx context.Context, registry *SnapshotStoreRegistry, aggregateID golphin.AggregateID) (golphin.Version, error) {
	stores, err := registry.storesFor(aggregateID)
	if err != nil {
		return 0, err
	}
	var results []snapshotVersionResult
	for _, store := range stores {
		prev := lastSnapshotVersionResult(results)
		if prev != nil && prev.err != nil && !prev.accessMode.allowFailure {
			break
		}
		mode := readMode(store.AccessControl())
		if !mode.policy.AllowAccess(snapshotVersionOutcome(prev), nil) {
			continue
		}
		version, err := FindLatestVersion(ctx, store, aggregateID)
		results = append(results, snapshotVersionResult{accessMode: mode, store: store, version: version, err: err})
	}
	if len(results) == 0 {
		return 0, SnapshotStoreMismatchError{AggregateKey: mustKey(registry, aggregateID)}
	}
	return maxSnapshotVersion(results)
}

type snapshotVersionResult struct {
	accessMode accessModeView
	store      *SnapshotStore
	version    golphin.Version
	err        error
}

func lastSnapshotVersionResult(results []snapshotVersionResult) *snapshotVersionResult {
	if len(results) == 0 {
		return nil
	}
	return &results[len(results)-1]
}

func snapshotVersionOutcome(prev *snapshotVersionResult) AccessOutcome {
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

func maxSnapshotVersion(results []snapshotVersionResult) (golphin.Version, error) {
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

func (r snapshotVersionResult) getOrThrow() (*golphin.Version, error) {
	if r.err != nil && !r.accessMode.allowFailure {
		return nil, r.err
	}
	if r.version <= golphin.MinVersion {
		return nil, nil
	}
	v := r.version
	return &v, nil
}

func mustKey(registry *SnapshotStoreRegistry, aggregateID golphin.AggregateID) golphin.AggregateKey {
	metadata, _ := registry.aggregateRegistry.FindByAggregateID(aggregateID)
	key, _ := metadata.KeyOf(aggregateID)
	return key
}

// writeResult is the outcome of a write operation (save/delete) for a store.
type writeResult struct {
	accessMode accessModeView
	err        error
}

func lastWriteResult(results []writeResult) *writeResult {
	if len(results) == 0 {
		return nil
	}
	return &results[len(results)-1]
}

func writeOutcome(prev *writeResult) AccessOutcome {
	if prev == nil {
		return AccessOutcome{}
	}
	if prev.err != nil {
		return AccessOutcome{Consulted: true, Err: prev.err}
	}
	return AccessOutcome{Consulted: true}
}

// foldWrite fans out a write operation across stores in priority order,
// applying write access policies.
func foldWrite(ctx context.Context, registry *SnapshotStoreRegistry, aggregateID golphin.AggregateID, f func(ctx context.Context, store *SnapshotStore) error, stores []*SnapshotStore) error {
	var results []writeResult
	for _, store := range stores {
		prev := lastWriteResult(results)
		if prev != nil && prev.err != nil && !prev.accessMode.allowFailure {
			break
		}
		mode := writeMode(store.AccessControl())
		if !mode.policy.AllowAccess(writeOutcome(prev), nil) {
			continue
		}
		err := f(ctx, store)
		results = append(results, writeResult{accessMode: mode, err: err})
	}
	if len(results) == 0 {
		return SnapshotStoreMismatchError{AggregateKey: mustKey(registry, aggregateID)}
	}
	last := results[len(results)-1]
	if last.err != nil && !last.accessMode.allowFailure {
		return last.err
	}
	return nil
}

// RegistrySaveSnapshot saves the snapshot to every store that allows it, in
// priority order.
func RegistrySaveSnapshot[ID golphin.AggregateID, A golphin.AggregateRoot[ID]](ctx context.Context, registry *SnapshotStoreRegistry, snapshot golphin.AggregateSnapshot[ID, A]) error {
	stores, err := registry.storesFor(snapshot.Root.ID())
	if err != nil {
		return err
	}
	return foldWrite(ctx, registry, snapshot.Root.ID(), func(ctx context.Context, store *SnapshotStore) error {
		return SaveSnapshot[ID, A](ctx, store, snapshot)
	}, stores)
}

// RegistryDeleteSnapshot removes the snapshot version from every store that
// allows it.
func RegistryDeleteSnapshot(ctx context.Context, registry *SnapshotStoreRegistry, aggregateID golphin.AggregateID, version golphin.Version) error {
	stores, err := registry.storesFor(aggregateID)
	if err != nil {
		return err
	}
	return foldWrite(ctx, registry, aggregateID, func(ctx context.Context, store *SnapshotStore) error {
		return DeleteSnapshot(ctx, store, aggregateID, version)
	}, stores)
}

// RegistryDeleteSnapshots removes all snapshots of the aggregate from every
// store that allows it.
func RegistryDeleteSnapshots(ctx context.Context, registry *SnapshotStoreRegistry, aggregateID golphin.AggregateID) error {
	stores, err := registry.storesFor(aggregateID)
	if err != nil {
		return err
	}
	return foldWrite(ctx, registry, aggregateID, func(ctx context.Context, store *SnapshotStore) error {
		return DeleteSnapshots(ctx, store, aggregateID)
	}, stores)
}

// RegistryFindSnapshot returns the snapshot at the given version across the
// stores, in priority order.
func RegistryFindSnapshot[ID golphin.AggregateID, A golphin.AggregateRoot[ID]](ctx context.Context, registry *SnapshotStoreRegistry, aggregateID ID, version golphin.Version) (*golphin.AggregateSnapshot[ID, A], error) {
	stores, err := registry.storesFor(aggregateID)
	if err != nil {
		return nil, err
	}
	end := version
	return foldSnapshot[ID, A](ctx, registry, aggregateID, readMode, &end,
		func(ctx context.Context, store *SnapshotStore, id ID) (*golphin.AggregateSnapshot[ID, A], error) {
			return FindSnapshot[ID, A](ctx, store, id, version)
		},
		func(ctx context.Context, store *SnapshotStore, id ID, v golphin.Version) (*golphin.AggregateSnapshot[ID, A], error) {
			return FindLatestSnapshotAfterVersion[ID, A](ctx, store, id, v)
		}, stores)
}

// RegistryFindLatestSnapshot returns the highest-version snapshot across the
// stores, in priority order.
func RegistryFindLatestSnapshot[ID golphin.AggregateID, A golphin.AggregateRoot[ID]](ctx context.Context, registry *SnapshotStoreRegistry, aggregateID ID) (*golphin.AggregateSnapshot[ID, A], error) {
	stores, err := registry.storesFor(aggregateID)
	if err != nil {
		return nil, err
	}
	return foldSnapshot[ID, A](ctx, registry, aggregateID, readMode, nil,
		func(ctx context.Context, store *SnapshotStore, id ID) (*golphin.AggregateSnapshot[ID, A], error) {
			return FindLatestSnapshot[ID, A](ctx, store, id)
		},
		func(ctx context.Context, store *SnapshotStore, id ID, v golphin.Version) (*golphin.AggregateSnapshot[ID, A], error) {
			return FindLatestSnapshotAfterVersion[ID, A](ctx, store, id, v)
		}, stores)
}

// RegistryFindLatestSnapshotAfterVersion returns the highest-version snapshot
// after the given version across the stores.
func RegistryFindLatestSnapshotAfterVersion[ID golphin.AggregateID, A golphin.AggregateRoot[ID]](ctx context.Context, registry *SnapshotStoreRegistry, aggregateID ID, version golphin.Version) (*golphin.AggregateSnapshot[ID, A], error) {
	stores, err := registry.storesFor(aggregateID)
	if err != nil {
		return nil, err
	}
	return foldSnapshot[ID, A](ctx, registry, aggregateID, readMode, nil,
		func(ctx context.Context, store *SnapshotStore, id ID) (*golphin.AggregateSnapshot[ID, A], error) {
			return FindLatestSnapshotAfterVersion[ID, A](ctx, store, id, version)
		},
		func(ctx context.Context, store *SnapshotStore, id ID, v golphin.Version) (*golphin.AggregateSnapshot[ID, A], error) {
			return FindLatestSnapshotAfterVersion[ID, A](ctx, store, id, v)
		}, stores)
}

// RegistryFindLatestSnapshotUpToVersion returns the highest-version snapshot up
// to the given version across the stores.
func RegistryFindLatestSnapshotUpToVersion[ID golphin.AggregateID, A golphin.AggregateRoot[ID]](ctx context.Context, registry *SnapshotStoreRegistry, aggregateID ID, version golphin.Version) (*golphin.AggregateSnapshot[ID, A], error) {
	stores, err := registry.storesFor(aggregateID)
	if err != nil {
		return nil, err
	}
	end := version
	return foldSnapshot[ID, A](ctx, registry, aggregateID, readMode, &end,
		func(ctx context.Context, store *SnapshotStore, id ID) (*golphin.AggregateSnapshot[ID, A], error) {
			return FindLatestSnapshotUpToVersion[ID, A](ctx, store, id, version)
		},
		func(ctx context.Context, store *SnapshotStore, id ID, v golphin.Version) (*golphin.AggregateSnapshot[ID, A], error) {
			return FindLatestSnapshotAfterVersion[ID, A](ctx, store, id, v)
		}, stores)
}

// foldSnapshot folds over the stores in priority order, chaining results and
// scheduling copy-up rewrites.
func foldSnapshot[ID golphin.AggregateID, A golphin.AggregateRoot[ID]](
	ctx context.Context,
	registry *SnapshotStoreRegistry,
	aggregateID ID,
	modeSelector func(SnapshotStoreAccessControl) accessModeView,
	endVersion *golphin.Version,
	f func(ctx context.Context, store *SnapshotStore, aggregateID ID) (*golphin.AggregateSnapshot[ID, A], error),
	fAfter func(ctx context.Context, store *SnapshotStore, aggregateID ID, version golphin.Version) (*golphin.AggregateSnapshot[ID, A], error),
	stores []*SnapshotStore,
) (*golphin.AggregateSnapshot[ID, A], error) {
	acc := &snapshotResults[ID, A]{}

	for _, store := range stores {
		if endVersion != nil && acc.latestSnapshot != nil && acc.latestSnapshot.Version == *endVersion {
			break
		}
		prev := acc.lastResult()
		if prev != nil && prev.err != nil && !prev.accessMode.allowFailure {
			break
		}
		mode := modeSelector(store.AccessControl())
		if !mode.policy.AllowAccess(outcomeOf(prev), nil) {
			continue
		}
		var snap *golphin.AggregateSnapshot[ID, A]
		var err error
		if endVersion == nil && acc.latestSnapshot != nil && fAfter != nil {
			snap, err = fAfter(ctx, store, aggregateID, acc.latestSnapshot.Version)
		} else {
			snap, err = f(ctx, store, aggregateID)
		}
		acc.add(ctx, snapshotResult[ID, A]{accessMode: mode, store: store, snapshot: snap, err: err})
	}

	if len(acc.results) == 0 {
		return nil, SnapshotStoreMismatchError{AggregateKey: mustKey(registry, aggregateID)}
	}
	if err := acc.awaitRewrite(); err != nil {
		return nil, err
	}
	last := acc.results[len(acc.results)-1]
	if _, err := last.getOrThrow(); err != nil {
		return nil, err
	}
	return acc.latestSnapshot, nil
}
