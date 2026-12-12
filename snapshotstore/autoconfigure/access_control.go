package autoconfigure

import (
	"fmt"

	"github.com/gustavogitzel/golphin/config"
	"github.com/gustavogitzel/golphin/snapshotstore"
)

// snapshotStoreAccessControl builds the snapshot store access control from
// config, starting from the permissive default and overriding only the fields
// the config explicitly sets. An empty `when` falls back to the default policy.
// Unlike the event store, the snapshot write mode has no write constraints.
func snapshotStoreAccessControl(cfg config.AccessControlConfig) (snapshotstore.SnapshotStoreAccessControl, error) {
	access := permissiveSnapshotAccess()

	if cfg.Read.When != "" {
		policy, err := parseSnapshotStoreReadAccessPolicy(cfg.Read.When)
		if err != nil {
			return snapshotstore.SnapshotStoreAccessControl{}, err
		}
		access.Read.Policy = policy
	}
	access.Read.AllowFailure = cfg.Read.AllowFailure

	if cfg.Read.Rewrite.When != "" {
		policy, err := parseSnapshotStoreRewriteAccessPolicy(cfg.Read.Rewrite.When)
		if err != nil {
			return snapshotstore.SnapshotStoreAccessControl{}, err
		}
		access.Read.Rewrite.Policy = policy
	}
	access.Read.Rewrite.AllowFailure = cfg.Read.Rewrite.AllowFailure

	if cfg.Write.When != "" {
		policy, err := parseSnapshotStoreWriteAccessPolicy(cfg.Write.When)
		if err != nil {
			return snapshotstore.SnapshotStoreAccessControl{}, err
		}
		access.Write.Policy = policy
	}
	access.Write.AllowFailure = cfg.Write.AllowFailure

	return access, nil
}

func parseSnapshotStoreReadAccessPolicy(when string) (snapshotstore.SnapshotStoreReadAccessPolicy, error) {
	switch when {
	case "never":
		return snapshotstore.SnapshotStoreReadAccessPolicyNever, nil
	case "always":
		return snapshotstore.SnapshotStoreReadAccessPolicyAlways, nil
	case "missing":
		return snapshotstore.SnapshotStoreReadAccessPolicyMissing, nil
	case "fail":
		return snapshotstore.SnapshotStoreReadAccessPolicyFail, nil
	case "missing-or-fail":
		return snapshotstore.SnapshotStoreReadAccessPolicyMissingOrFail, nil
	default:
		return 0, fmt.Errorf("snapshot-store read access policy: unknown when %q", when)
	}
}

func parseSnapshotStoreWriteAccessPolicy(when string) (snapshotstore.SnapshotStoreWriteAccessPolicy, error) {
	switch when {
	case "never":
		return snapshotstore.SnapshotStoreWriteAccessPolicyNever, nil
	case "always":
		return snapshotstore.SnapshotStoreWriteAccessPolicyAlways, nil
	case "fail":
		return snapshotstore.SnapshotStoreWriteAccessPolicyFail, nil
	default:
		return 0, fmt.Errorf("snapshot-store write access policy: unknown when %q", when)
	}
}

func parseSnapshotStoreRewriteAccessPolicy(when string) (snapshotstore.SnapshotStoreRewriteAccessPolicy, error) {
	switch when {
	case "never":
		return snapshotstore.SnapshotStoreRewriteAccessPolicyNever, nil
	case "missing":
		return snapshotstore.SnapshotStoreRewriteAccessPolicyMissing, nil
	default:
		return 0, fmt.Errorf("snapshot-store rewrite access policy: unknown when %q", when)
	}
}
