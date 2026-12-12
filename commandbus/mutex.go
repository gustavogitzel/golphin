package commandbus

import "time"

// MutexHandlerConfig declares the mutex configuration for a command handler.
type MutexHandlerConfig struct {
	// TTL is the lock validity duration.
	TTL time.Duration
	// ContinueWithUnexpectedError executes the handler without a lock when an
	// unexpected error happens during lock/release (e.g. Redis down), instead of
	// failing the command.
	ContinueWithUnexpectedError bool
}

// MutexCommandHandler is implemented by command handlers that want their
// execution serialized via a distributed lock. AsHandler preserves this marker
// through the non-generic CommandHandler boundary so the
// commandbus/mutex.NewMutexCommandHandlerMiddleware can detect it.
type MutexCommandHandler interface {
	MutexConfig() MutexHandlerConfig
}

// mutexAwareHandler carries the mutex configuration through the non-generic
// CommandHandler boundary.
type mutexAwareHandler struct {
	CommandHandler
	config MutexHandlerConfig
}

func (h mutexAwareHandler) MutexConfig() MutexHandlerConfig { return h.config }
