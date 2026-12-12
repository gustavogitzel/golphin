package eventstore

import (
	"errors"
	"testing"
)

func noPrevious() AccessOutcome   { return AccessOutcome{} }
func missing() AccessOutcome      { return AccessOutcome{Consulted: true} }
func found(v int64) AccessOutcome { return AccessOutcome{Consulted: true, Value: &v} }
func failed(err error) AccessOutcome {
	return AccessOutcome{Consulted: true, Err: err}
}

func cur(v int64) *int64 { return &v }

func TestReadPolicyAllowAccess(t *testing.T) {
	boom := errors.New("boom")
	cases := []struct {
		name     string
		policy   EventStoreReadAccessPolicy
		previous AccessOutcome
		current  *int64
		want     bool
	}{
		// NEVER
		{"never-no-previous", EventStoreReadAccessPolicyNever, noPrevious(), nil, false},
		{"never-missing", EventStoreReadAccessPolicyNever, missing(), nil, false},
		{"never-found", EventStoreReadAccessPolicyNever, found(5), nil, false},
		{"never-failed", EventStoreReadAccessPolicyNever, failed(boom), nil, false},

		// ALWAYS
		{"always-no-previous", EventStoreReadAccessPolicyAlways, noPrevious(), nil, true},
		{"always-missing", EventStoreReadAccessPolicyAlways, missing(), nil, true},
		{"always-found", EventStoreReadAccessPolicyAlways, found(5), nil, true},
		{"always-failed", EventStoreReadAccessPolicyAlways, failed(boom), nil, true},

		// MISSING
		{"missing-no-previous", EventStoreReadAccessPolicyMissing, noPrevious(), nil, true},
		{"missing-missing", EventStoreReadAccessPolicyMissing, missing(), nil, true},
		{"missing-found", EventStoreReadAccessPolicyMissing, found(5), nil, false},
		{"missing-failed", EventStoreReadAccessPolicyMissing, failed(boom), nil, false},

		// FAIL
		{"fail-no-previous", EventStoreReadAccessPolicyFail, noPrevious(), nil, false},
		{"fail-missing", EventStoreReadAccessPolicyFail, missing(), nil, false},
		{"fail-found", EventStoreReadAccessPolicyFail, found(5), nil, false},
		{"fail-failed", EventStoreReadAccessPolicyFail, failed(boom), nil, true},

		// MISSING_OR_FAIL
		{"mof-no-previous", EventStoreReadAccessPolicyMissingOrFail, noPrevious(), nil, true},
		{"mof-missing", EventStoreReadAccessPolicyMissingOrFail, missing(), nil, true},
		{"mof-found", EventStoreReadAccessPolicyMissingOrFail, found(5), nil, false},
		{"mof-failed", EventStoreReadAccessPolicyMissingOrFail, failed(boom), nil, true},

		// rewrite comparison (current provided)
		{"missing-rewrite-allowed", EventStoreReadAccessPolicyMissing, found(3), cur(0), true},
		{"missing-rewrite-empty", EventStoreReadAccessPolicyMissing, found(0), cur(0), false},
		{"missing-rewrite-missing-prev", EventStoreReadAccessPolicyMissing, missing(), cur(0), false},
	}
	for _, c := range cases {
		if got := c.policy.AllowAccess(c.previous, c.current); got != c.want {
			t.Fatalf("%s: AllowAccess(%+v, %v) = %v, want %v", c.name, c.previous, c.current, got, c.want)
		}
	}
}

func TestWritePolicyAllowAccess(t *testing.T) {
	boom := errors.New("boom")
	cases := []struct {
		name     string
		policy   EventStoreWriteAccessPolicy
		previous AccessOutcome
		want     bool
	}{
		{"never", EventStoreWriteAccessPolicyNever, noPrevious(), false},
		{"always", EventStoreWriteAccessPolicyAlways, noPrevious(), true},
		{"fail-no-previous", EventStoreWriteAccessPolicyFail, noPrevious(), false},
		{"fail-failed", EventStoreWriteAccessPolicyFail, failed(boom), true},
		{"fail-found", EventStoreWriteAccessPolicyFail, found(5), false},
	}
	for _, c := range cases {
		if got := c.policy.AllowAccess(c.previous, nil); got != c.want {
			t.Fatalf("%s: AllowAccess(%+v, nil) = %v, want %v", c.name, c.previous, got, c.want)
		}
	}
}

func TestRewritePolicyAllowAccess(t *testing.T) {
	cases := []struct {
		name     string
		policy   EventStoreRewriteAccessPolicy
		previous AccessOutcome
		current  *int64
		want     bool
	}{
		{"never", EventStoreRewriteAccessPolicyNever, found(3), cur(0), false},
		{"missing-rewrite", EventStoreRewriteAccessPolicyMissing, found(3), cur(0), true},
		{"missing-empty", EventStoreRewriteAccessPolicyMissing, found(0), cur(0), false},
	}
	for _, c := range cases {
		if got := c.policy.AllowAccess(c.previous, c.current); got != c.want {
			t.Fatalf("%s: AllowAccess(%+v, %v) = %v, want %v", c.name, c.previous, c.current, got, c.want)
		}
	}
}

func TestPolicyFlags(t *testing.T) {
	if EventStoreReadAccessPolicyNever.DependsOnPreviousResult() {
		t.Fatal("NEVER must not depend on previous result")
	}
	if !EventStoreReadAccessPolicyMissing.DependsOnPreviousResult() {
		t.Fatal("MISSING must depend on previous result")
	}
	if !EventStoreReadAccessPolicyFail.DependsOnFailureResult() {
		t.Fatal("FAIL must depend on failure result")
	}
	if !EventStoreReadAccessPolicyMissingOrFail.DependsOnFailureResult() {
		t.Fatal("MISSING_OR_FAIL must depend on failure result")
	}
	if EventStoreRewriteAccessPolicyMissing.DependsOnFailureResult() {
		t.Fatal("rewrite MISSING must not depend on failure result")
	}
}
