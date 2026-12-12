package snapshotstore

// AccessOutcome describes the result of consulting a higher-priority snapshot
// store. It encodes the Result<T?> semantics:
//   - Consulted == false                      → no previous store (first store)
//   - Consulted && Value == nil && Err == nil → previous store found nothing (missing)
//   - Consulted && Value != nil               → previous store found a value
//   - Consulted && Err != nil                 → previous store failed
type AccessOutcome struct {
	Consulted bool
	Value     *int64
	Err       error
}

// SnapshotStoreReadAccessPolicy controls when a store is read based on the
// outcome of higher-priority stores.
type SnapshotStoreReadAccessPolicy int

const (
	SnapshotStoreReadAccessPolicyNever SnapshotStoreReadAccessPolicy = iota
	SnapshotStoreReadAccessPolicyAlways
	SnapshotStoreReadAccessPolicyMissing
	SnapshotStoreReadAccessPolicyFail
	SnapshotStoreReadAccessPolicyMissingOrFail
)

func (p SnapshotStoreReadAccessPolicy) DependsOnPreviousResult() bool {
	switch p {
	case SnapshotStoreReadAccessPolicyMissing, SnapshotStoreReadAccessPolicyFail, SnapshotStoreReadAccessPolicyMissingOrFail:
		return true
	default:
		return false
	}
}

func (p SnapshotStoreReadAccessPolicy) DependsOnFailureResult() bool {
	switch p {
	case SnapshotStoreReadAccessPolicyFail, SnapshotStoreReadAccessPolicyMissingOrFail:
		return true
	default:
		return false
	}
}

// AllowAccess reports whether this store should be consulted given the previous
// store's outcome and, optionally, the value this store would contribute.
func (p SnapshotStoreReadAccessPolicy) AllowAccess(previous AccessOutcome, current *int64) bool {
	switch p {
	case SnapshotStoreReadAccessPolicyNever:
		return false
	case SnapshotStoreReadAccessPolicyAlways:
		return allowAlways(previous, current)
	case SnapshotStoreReadAccessPolicyMissing:
		return allowMissing(previous, current)
	case SnapshotStoreReadAccessPolicyFail:
		return allowFail(previous, current)
	case SnapshotStoreReadAccessPolicyMissingOrFail:
		return allowMissingOrFail(previous, current)
	default:
		return false
	}
}

func (p SnapshotStoreReadAccessPolicy) String() string {
	switch p {
	case SnapshotStoreReadAccessPolicyNever:
		return "NEVER"
	case SnapshotStoreReadAccessPolicyAlways:
		return "ALWAYS"
	case SnapshotStoreReadAccessPolicyMissing:
		return "MISSING"
	case SnapshotStoreReadAccessPolicyFail:
		return "FAIL"
	case SnapshotStoreReadAccessPolicyMissingOrFail:
		return "MISSING_OR_FAIL"
	default:
		return "UNKNOWN"
	}
}

// SnapshotStoreWriteAccessPolicy controls when a store is written based on the
// outcome of higher-priority stores.
type SnapshotStoreWriteAccessPolicy int

const (
	SnapshotStoreWriteAccessPolicyNever SnapshotStoreWriteAccessPolicy = iota
	SnapshotStoreWriteAccessPolicyAlways
	SnapshotStoreWriteAccessPolicyFail
)

func (p SnapshotStoreWriteAccessPolicy) DependsOnPreviousResult() bool {
	return p == SnapshotStoreWriteAccessPolicyFail
}

func (p SnapshotStoreWriteAccessPolicy) DependsOnFailureResult() bool {
	return p == SnapshotStoreWriteAccessPolicyFail
}

// AllowAccess reports whether this store should be written given the previous
// store's outcome and, optionally, the value this store would contribute.
func (p SnapshotStoreWriteAccessPolicy) AllowAccess(previous AccessOutcome, current *int64) bool {
	switch p {
	case SnapshotStoreWriteAccessPolicyNever:
		return false
	case SnapshotStoreWriteAccessPolicyAlways:
		return allowAlways(previous, current)
	case SnapshotStoreWriteAccessPolicyFail:
		return allowFail(previous, current)
	default:
		return false
	}
}

func (p SnapshotStoreWriteAccessPolicy) String() string {
	switch p {
	case SnapshotStoreWriteAccessPolicyNever:
		return "NEVER"
	case SnapshotStoreWriteAccessPolicyAlways:
		return "ALWAYS"
	case SnapshotStoreWriteAccessPolicyFail:
		return "FAIL"
	default:
		return "UNKNOWN"
	}
}

// SnapshotStoreRewriteAccessPolicy controls when snapshots missing from a
// higher-priority store are copied down (rewritten) to this store.
type SnapshotStoreRewriteAccessPolicy int

const (
	SnapshotStoreRewriteAccessPolicyNever SnapshotStoreRewriteAccessPolicy = iota
	SnapshotStoreRewriteAccessPolicyMissing
)

func (p SnapshotStoreRewriteAccessPolicy) DependsOnPreviousResult() bool {
	return p == SnapshotStoreRewriteAccessPolicyMissing
}

func (p SnapshotStoreRewriteAccessPolicy) DependsOnFailureResult() bool { return false }

// AllowAccess reports whether a rewrite should happen given the previous
// store's outcome and the value this store would contribute.
func (p SnapshotStoreRewriteAccessPolicy) AllowAccess(previous AccessOutcome, current *int64) bool {
	switch p {
	case SnapshotStoreRewriteAccessPolicyNever:
		return false
	case SnapshotStoreRewriteAccessPolicyMissing:
		return allowMissing(previous, current)
	default:
		return false
	}
}

func (p SnapshotStoreRewriteAccessPolicy) String() string {
	switch p {
	case SnapshotStoreRewriteAccessPolicyNever:
		return "NEVER"
	case SnapshotStoreRewriteAccessPolicyMissing:
		return "MISSING"
	default:
		return "UNKNOWN"
	}
}

func allowAlways(previous AccessOutcome, current *int64) bool {
	if !previous.Consulted {
		return true
	}
	if previous.Err != nil {
		return current == nil
	}
	if current == nil {
		return true
	}
	return previous.Value != nil && *current < *previous.Value
}

func allowMissing(previous AccessOutcome, current *int64) bool {
	if !previous.Consulted {
		return true
	}
	if previous.Err != nil {
		return false
	}
	if current == nil {
		return previous.Value == nil
	}
	return previous.Value != nil && *current < *previous.Value
}

func allowFail(previous AccessOutcome, current *int64) bool {
	if !previous.Consulted {
		return false
	}
	if previous.Err != nil {
		return current == nil
	}
	return false
}

func allowMissingOrFail(previous AccessOutcome, current *int64) bool {
	if !previous.Consulted {
		return true
	}
	if previous.Err != nil {
		return current == nil
	}
	if current == nil {
		return previous.Value == nil
	}
	return previous.Value != nil && *current < *previous.Value
}
