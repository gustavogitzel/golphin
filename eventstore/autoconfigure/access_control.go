package autoconfigure

import (
	"fmt"

	"github.com/gustavogitzel/golphin/config"
	"github.com/gustavogitzel/golphin/eventstore"
)

// eventStoreAccessControl builds the event store access control from config,
// starting from the permissive default and overriding only the fields the config
// explicitly sets. An empty `when` falls back to the default policy.
func eventStoreAccessControl(cfg config.AccessControlConfig) (eventstore.EventStoreAccessControl, error) {
	access := permissiveEventAccess()

	if cfg.Read.When != "" {
		policy, err := parseEventStoreReadAccessPolicy(cfg.Read.When)
		if err != nil {
			return eventstore.EventStoreAccessControl{}, err
		}
		access.Read.Policy = policy
	}
	access.Read.AllowFailure = cfg.Read.AllowFailure

	if cfg.Read.Rewrite.When != "" {
		policy, err := parseEventStoreRewriteAccessPolicy(cfg.Read.Rewrite.When)
		if err != nil {
			return eventstore.EventStoreAccessControl{}, err
		}
		access.Read.Rewrite.Policy = policy
	}
	access.Read.Rewrite.AllowFailure = cfg.Read.Rewrite.AllowFailure

	if cfg.Write.When != "" {
		policy, err := parseEventStoreWriteAccessPolicy(cfg.Write.When)
		if err != nil {
			return eventstore.EventStoreAccessControl{}, err
		}
		access.Write.Policy = policy
	}
	access.Write.AllowFailure = cfg.Write.AllowFailure

	if cfg.Write.Constraints != nil {
		constraints, err := eventstore.NewEventStoreWriteConstraints(
			cfg.Write.Constraints.MaxEventStreamSize,
			cfg.Write.Constraints.MaxEventStreamVersionSize,
			cfg.Write.Constraints.MaxEventStreamVersionSizeInBytes,
		)
		if err != nil {
			return eventstore.EventStoreAccessControl{}, fmt.Errorf("event-store write constraints: %w", err)
		}
		access.Write.Constraints = constraints
	}

	return access, nil
}

func parseEventStoreReadAccessPolicy(when string) (eventstore.EventStoreReadAccessPolicy, error) {
	switch when {
	case "never":
		return eventstore.EventStoreReadAccessPolicyNever, nil
	case "always":
		return eventstore.EventStoreReadAccessPolicyAlways, nil
	case "missing":
		return eventstore.EventStoreReadAccessPolicyMissing, nil
	case "fail":
		return eventstore.EventStoreReadAccessPolicyFail, nil
	case "missing-or-fail":
		return eventstore.EventStoreReadAccessPolicyMissingOrFail, nil
	default:
		return 0, fmt.Errorf("event-store read access policy: unknown when %q", when)
	}
}

func parseEventStoreWriteAccessPolicy(when string) (eventstore.EventStoreWriteAccessPolicy, error) {
	switch when {
	case "never":
		return eventstore.EventStoreWriteAccessPolicyNever, nil
	case "always":
		return eventstore.EventStoreWriteAccessPolicyAlways, nil
	case "fail":
		return eventstore.EventStoreWriteAccessPolicyFail, nil
	default:
		return 0, fmt.Errorf("event-store write access policy: unknown when %q", when)
	}
}

func parseEventStoreRewriteAccessPolicy(when string) (eventstore.EventStoreRewriteAccessPolicy, error) {
	switch when {
	case "never":
		return eventstore.EventStoreRewriteAccessPolicyNever, nil
	case "missing":
		return eventstore.EventStoreRewriteAccessPolicyMissing, nil
	default:
		return 0, fmt.Errorf("event-store rewrite access policy: unknown when %q", when)
	}
}
