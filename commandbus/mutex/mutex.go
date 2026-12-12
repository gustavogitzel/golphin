// Package mutex serializes command handler execution through a distributed
// lock. MutexCommandHandler is wrapped by the
// NewMutexCommandHandlerMiddleware so its execution runs inside
// mutex.WithLock(resourceKey, ttl, execution), honoring
// ContinueWithUnexpectedError.
package mutex

import (
	"context"
	"errors"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/commandbus"
	golphinmutex "github.com/gustavogitzel/golphin/mutex"
)

// AggregateRegistry is the minimal registry the mutex middleware consumes to
// resolve an aggregate id back to its aggregate name (the resource key type).
type AggregateRegistry interface {
	FindByAggregateID(id golphin.AggregateID) (golphin.AggregateMetadata, error)
}

// NewMutexCommandHandlerMiddleware builds a commandbus.CommandHandlerMiddleware
// that serializes handler execution with a distributed lock for handlers that
// implement commandbus.MutexCommandHandler. It is a no-op for other handlers.
// The registry resolves the aggregate name used as the resource key type (the id
// no longer carries its aggregate type name).
func NewMutexCommandHandlerMiddleware(m *golphinmutex.Mutex, registry AggregateRegistry) commandbus.CommandHandlerMiddleware {
	return func(handler commandbus.CommandHandler) commandbus.CommandHandler {
		mh, ok := handler.(commandbus.MutexCommandHandler)
		if !ok {
			return handler
		}
		cfg := mh.MutexConfig()
		return commandbus.CommandHandlerFunc(func(ctx context.Context, command commandbus.Command) (any, error) {
			metadata, err := registry.FindByAggregateID(command.AggregateID())
			if err != nil {
				return nil, err
			}
			resourceKey := golphinmutex.NewResourceKey(
				golphinmutex.ResourceID(command.AggregateID().String()),
				golphinmutex.ResourceType(metadata.Name),
			)
			result, err := golphinmutex.WithLock(ctx, m, resourceKey, cfg.TTL, func(ctx context.Context) (any, error) {
				return handler.Handle(ctx, command)
			})
			var unexpected golphinmutex.UnexpectedError
			if errors.As(err, &unexpected) && cfg.ContinueWithUnexpectedError {
				return handler.Handle(ctx, command)
			}
			return result, err
		})
	}
}
