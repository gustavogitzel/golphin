package snapshotstore

import (
	"errors"
	"testing"

	"github.com/gustavogitzel/golphin"
)

func i64(n int64) *int64 { return &n }

func notConsulted() AccessOutcome { return AccessOutcome{} }
func missing() AccessOutcome      { return AccessOutcome{Consulted: true} }
func found(v int64) AccessOutcome { return AccessOutcome{Consulted: true, Value: &v} }
func failed() AccessOutcome       { return AccessOutcome{Consulted: true, Err: errors.New("boom")} }

func TestReadPolicyAllowAccess(t *testing.T) {
	cases := []struct {
		policy   SnapshotStoreReadAccessPolicy
		previous AccessOutcome
		current  *int64
		want     bool
	}{
		{SnapshotStoreReadAccessPolicyNever, notConsulted(), nil, false},
		{SnapshotStoreReadAccessPolicyAlways, notConsulted(), nil, true},
		{SnapshotStoreReadAccessPolicyAlways, missing(), nil, true},
		{SnapshotStoreReadAccessPolicyAlways, found(3), nil, true},
		{SnapshotStoreReadAccessPolicyAlways, failed(), nil, true},
		{SnapshotStoreReadAccessPolicyAlways, found(3), i64(2), true},
		{SnapshotStoreReadAccessPolicyAlways, found(3), i64(3), false},
		{SnapshotStoreReadAccessPolicyAlways, failed(), i64(1), false},
		{SnapshotStoreReadAccessPolicyMissing, notConsulted(), nil, true},
		{SnapshotStoreReadAccessPolicyMissing, missing(), nil, true},
		{SnapshotStoreReadAccessPolicyMissing, found(3), nil, false},
		{SnapshotStoreReadAccessPolicyMissing, failed(), nil, false},
		{SnapshotStoreReadAccessPolicyFail, notConsulted(), nil, false},
		{SnapshotStoreReadAccessPolicyFail, failed(), nil, true},
		{SnapshotStoreReadAccessPolicyFail, failed(), i64(1), false},
		{SnapshotStoreReadAccessPolicyFail, missing(), nil, false},
		{SnapshotStoreReadAccessPolicyMissingOrFail, notConsulted(), nil, true},
		{SnapshotStoreReadAccessPolicyMissingOrFail, missing(), nil, true},
		{SnapshotStoreReadAccessPolicyMissingOrFail, failed(), nil, true},
		{SnapshotStoreReadAccessPolicyMissingOrFail, found(3), nil, false},
	}
	for _, c := range cases {
		if got := c.policy.AllowAccess(c.previous, c.current); got != c.want {
			t.Errorf("%v.AllowAccess(%+v, %v) = %v, want %v", c.policy, c.previous, c.current, got, c.want)
		}
	}
}

func TestWritePolicyAllowAccess(t *testing.T) {
	cases := []struct {
		policy   SnapshotStoreWriteAccessPolicy
		previous AccessOutcome
		current  *int64
		want     bool
	}{
		{SnapshotStoreWriteAccessPolicyNever, notConsulted(), nil, false},
		{SnapshotStoreWriteAccessPolicyAlways, notConsulted(), nil, true},
		{SnapshotStoreWriteAccessPolicyAlways, failed(), nil, true},
		{SnapshotStoreWriteAccessPolicyAlways, found(3), nil, true},
		{SnapshotStoreWriteAccessPolicyFail, notConsulted(), nil, false},
		{SnapshotStoreWriteAccessPolicyFail, failed(), nil, true},
		{SnapshotStoreWriteAccessPolicyFail, missing(), nil, false},
	}
	for _, c := range cases {
		if got := c.policy.AllowAccess(c.previous, c.current); got != c.want {
			t.Errorf("%v.AllowAccess(%+v, %v) = %v, want %v", c.policy, c.previous, c.current, got, c.want)
		}
	}
}

func TestRewritePolicyAllowAccess(t *testing.T) {
	cases := []struct {
		policy   SnapshotStoreRewriteAccessPolicy
		previous AccessOutcome
		current  *int64
		want     bool
	}{
		{SnapshotStoreRewriteAccessPolicyNever, notConsulted(), nil, false},
		{SnapshotStoreRewriteAccessPolicyMissing, notConsulted(), nil, true},
		{SnapshotStoreRewriteAccessPolicyMissing, missing(), nil, true},
		{SnapshotStoreRewriteAccessPolicyMissing, found(3), i64(2), true},
		{SnapshotStoreRewriteAccessPolicyMissing, found(3), i64(3), false},
		{SnapshotStoreRewriteAccessPolicyMissing, failed(), nil, false},
	}
	for _, c := range cases {
		if got := c.policy.AllowAccess(c.previous, c.current); got != c.want {
			t.Errorf("%v.AllowAccess(%+v, %v) = %v, want %v", c.policy, c.previous, c.current, got, c.want)
		}
	}
}

func TestPolicyDependenciesAndString(t *testing.T) {
	if !SnapshotStoreReadAccessPolicyMissing.DependsOnPreviousResult() {
		t.Error("MISSING must depend on previous result")
	}
	if SnapshotStoreReadAccessPolicyAlways.DependsOnPreviousResult() {
		t.Error("ALWAYS must not depend on previous result")
	}
	if !SnapshotStoreReadAccessPolicyFail.DependsOnFailureResult() {
		t.Error("FAIL must depend on failure result")
	}
	if SnapshotStoreWriteAccessPolicyAlways.DependsOnFailureResult() {
		t.Error("write ALWAYS must not depend on failure result")
	}
	if SnapshotStoreRewriteAccessPolicyMissing.DependsOnFailureResult() {
		t.Error("rewrite MISSING must not depend on failure result")
	}
	if got := SnapshotStoreReadAccessPolicyMissingOrFail.String(); got != "MISSING_OR_FAIL" {
		t.Errorf("String() = %q, want MISSING_OR_FAIL", got)
	}
	if got := SnapshotStoreWriteAccessPolicyFail.String(); got != "FAIL" {
		t.Errorf("String() = %q, want FAIL", got)
	}
	if got := SnapshotStoreRewriteAccessPolicyNever.String(); got != "NEVER" {
		t.Errorf("String() = %q, want NEVER", got)
	}
	if got := SnapshotPersistenceMode(99).String(); got != "UNKNOWN" {
		t.Errorf("unknown mode String() = %q, want UNKNOWN", got)
	}
}

func TestRawAggregateSnapshotEqual(t *testing.T) {
	id := golphin.AggregateKey{AggregateType: "test", AggregateID: "agg-1"}
	a := RawAggregateSnapshot{SnapshotID: id, Version: 1, Schema: "s", Data: []byte("x")}
	b := RawAggregateSnapshot{SnapshotID: id, Version: 1, Schema: "s", Data: []byte("x")}
	if !a.Equal(b) {
		t.Error("equal snapshots must compare equal")
	}
	b.Data = []byte("y")
	if a.Equal(b) {
		t.Error("differing data must not compare equal")
	}
	a.Data = nil
	b.Data = nil
	if !a.Equal(b) {
		t.Error("nil data must compare equal to nil data")
	}
}
