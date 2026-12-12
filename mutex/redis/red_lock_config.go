package redis

import (
	"errors"

	"github.com/gustavogitzel/golphin/mutex"
)

// RedLockConfig configures a RedLock.
type RedLockConfig struct {
	ServicePrefix    string
	ConsistencyLevel ConsistencyLevel
	Connections      []RedisConnection
}

// NewRedLock builds a validated RedLock. ServicePrefix, ConsistencyLevel and at
// least one connection are required. The consistency level is validated against
// the number of connections (ALL requires >= 1; QUORUM requires > 2).
func NewRedLock(cfg RedLockConfig) (mutex.Lock, error) {
	if cfg.ServicePrefix == "" {
		return nil, errors.New("the 'servicePrefix' property of RedLock must be specified")
	}
	if cfg.ConsistencyLevel == 0 {
		return nil, errors.New("the 'consistencyLevel' property of RedLock must be specified")
	}
	if len(cfg.Connections) == 0 {
		return nil, errors.New("at least one RedisConnection is required")
	}
	if err := validateConsistencyLevel(cfg.ConsistencyLevel, cfg.Connections); err != nil {
		return nil, err
	}
	return &RedLock{
		servicePrefix:    cfg.ServicePrefix,
		consistencyLevel: cfg.ConsistencyLevel,
		connections:      cfg.Connections,
	}, nil
}

func validateConsistencyLevel(level ConsistencyLevel, connections []RedisConnection) error {
	switch level {
	case All:
		if len(connections) == 0 {
			return errors.New("when consistency level is 'all', the number of connections must be greater than or equal to 1")
		}
	case Quorum:
		if len(connections) <= 2 {
			return errors.New("when consistency level is 'quorum', the number of connections must be greater than 2")
		}
	}
	return nil
}
