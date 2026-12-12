package eventstore

// AccessOutcome describes the result of consulting a higher-priority event
// store. It encodes the Result<T?> semantics:
//   - Consulted == false                    → no previous store (first store)
//   - Consulted && Value == nil && Err == nil → previous store found nothing (missing)
//   - Consulted && Value != nil             → previous store found a value
//   - Consulted && Err != nil               → previous store failed
type AccessOutcome struct {
	Consulted bool
	Value     *int64
	Err       error
}

// EventStoreReadAccessPolicy controls when a store is read based on the outcome
// of higher-priority stores.
type EventStoreReadAccessPolicy int

const (
	EventStoreReadAccessPolicyNever EventStoreReadAccessPolicy = iota
	EventStoreReadAccessPolicyAlways
	EventStoreReadAccessPolicyMissing
	EventStoreReadAccessPolicyFail
	EventStoreReadAccessPolicyMissingOrFail
)

func (p EventStoreReadAccessPolicy) DependsOnPreviousResult() bool {
	switch p {
	case EventStoreReadAccessPolicyMissing, EventStoreReadAccessPolicyFail, EventStoreReadAccessPolicyMissingOrFail:
		return true
	default:
		return false
	}
}

func (p EventStoreReadAccessPolicy) DependsOnFailureResult() bool {
	switch p {
	case EventStoreReadAccessPolicyFail, EventStoreReadAccessPolicyMissingOrFail:
		return true
	default:
		return false
	}
}

// AllowAccess reports whether this store should be consulted given the previous
// store's outcome and, optionally, the value this store would contribute.
func (p EventStoreReadAccessPolicy) AllowAccess(previous AccessOutcome, current *int64) bool {
	switch p {
	case EventStoreReadAccessPolicyNever:
		return false
	case EventStoreReadAccessPolicyAlways:
		return allowAlways(previous, current)
	case EventStoreReadAccessPolicyMissing:
		return allowMissing(previous, current)
	case EventStoreReadAccessPolicyFail:
		return allowFail(previous, current)
	case EventStoreReadAccessPolicyMissingOrFail:
		return allowMissingOrFail(previous, current)
	default:
		return false
	}
}

func (p EventStoreReadAccessPolicy) String() string {
	switch p {
	case EventStoreReadAccessPolicyNever:
		return "NEVER"
	case EventStoreReadAccessPolicyAlways:
		return "ALWAYS"
	case EventStoreReadAccessPolicyMissing:
		return "MISSING"
	case EventStoreReadAccessPolicyFail:
		return "FAIL"
	case EventStoreReadAccessPolicyMissingOrFail:
		return "MISSING_OR_FAIL"
	default:
		return "UNKNOWN"
	}
}

// EventStoreWriteAccessPolicy controls when a store is written based on the
// outcome of higher-priority stores.
type EventStoreWriteAccessPolicy int

const (
	EventStoreWriteAccessPolicyNever EventStoreWriteAccessPolicy = iota
	EventStoreWriteAccessPolicyAlways
	EventStoreWriteAccessPolicyFail
)

func (p EventStoreWriteAccessPolicy) DependsOnPreviousResult() bool {
	return p == EventStoreWriteAccessPolicyFail
}

func (p EventStoreWriteAccessPolicy) DependsOnFailureResult() bool {
	return p == EventStoreWriteAccessPolicyFail
}

// AllowAccess reports whether this store should be written given the previous
// store's outcome and, optionally, the value this store would contribute.
func (p EventStoreWriteAccessPolicy) AllowAccess(previous AccessOutcome, current *int64) bool {
	switch p {
	case EventStoreWriteAccessPolicyNever:
		return false
	case EventStoreWriteAccessPolicyAlways:
		return allowAlways(previous, current)
	case EventStoreWriteAccessPolicyFail:
		return allowFail(previous, current)
	default:
		return false
	}
}

func (p EventStoreWriteAccessPolicy) String() string {
	switch p {
	case EventStoreWriteAccessPolicyNever:
		return "NEVER"
	case EventStoreWriteAccessPolicyAlways:
		return "ALWAYS"
	case EventStoreWriteAccessPolicyFail:
		return "FAIL"
	default:
		return "UNKNOWN"
	}
}

// EventStoreRewriteAccessPolicy controls when versions missing from a
// higher-priority store are copied down (rewritten) to this store.
type EventStoreRewriteAccessPolicy int

const (
	EventStoreRewriteAccessPolicyNever EventStoreRewriteAccessPolicy = iota
	EventStoreRewriteAccessPolicyMissing
)

func (p EventStoreRewriteAccessPolicy) DependsOnPreviousResult() bool {
	return p == EventStoreRewriteAccessPolicyMissing
}

func (p EventStoreRewriteAccessPolicy) DependsOnFailureResult() bool { return false }

// AllowAccess reports whether a rewrite should happen given the previous
// store's outcome and the value this store would contribute.
func (p EventStoreRewriteAccessPolicy) AllowAccess(previous AccessOutcome, current *int64) bool {
	switch p {
	case EventStoreRewriteAccessPolicyNever:
		return false
	case EventStoreRewriteAccessPolicyMissing:
		return allowMissing(previous, current)
	default:
		return false
	}
}

func (p EventStoreRewriteAccessPolicy) String() string {
	switch p {
	case EventStoreRewriteAccessPolicyNever:
		return "NEVER"
	case EventStoreRewriteAccessPolicyMissing:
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
