package commandbus

import (
	"context"
	"fmt"
	"reflect"
)

// CommandHandlerRegistry routes commands to handlers.
type CommandHandlerRegistry interface {
	Handle(ctx context.Context, command HandledCommand) (any, error)
}

// commandHandlerRegistry resolves the handler for a command.
type commandHandlerRegistry struct {
	handlers                  map[reflect.Type]CommandHandler
	middlewares               []HandlerMiddleware
	commandHandlerMiddlewares []CommandHandlerMiddleware
}

// HandlerOption configures a commandHandlerRegistry.
type HandlerOption func(*handlerRegistryConfig) error

type handlerRegistryConfig struct {
	handlers                  map[reflect.Type]CommandHandler
	middlewares               []HandlerMiddleware
	commandHandlerMiddlewares []CommandHandlerMiddleware
}

// WithHandler registers a handler for a command type.
func WithHandler[C Command](h Handler[C]) HandlerOption {
	return func(c *handlerRegistryConfig) error {
		t := reflect.TypeFor[C]()
		if _, ok := c.handlers[t]; ok {
			return fmt.Errorf("command type %q already has a handler", t)
		}
		c.handlers[t] = AsHandler(h)
		return nil
	}
}

// WithHandlerMiddleware adds handler middlewares.
func WithHandlerMiddleware(ds ...HandlerMiddleware) HandlerOption {
	return func(c *handlerRegistryConfig) error {
		c.middlewares = append(c.middlewares, ds...)
		return nil
	}
}

// WithCommandHandlerMiddleware adds middlewares that wrap the resolved command
// handler (inside the handler middlewares) before execution.
func WithCommandHandlerMiddleware(ds ...CommandHandlerMiddleware) HandlerOption {
	return func(c *handlerRegistryConfig) error {
		c.commandHandlerMiddlewares = append(c.commandHandlerMiddlewares, ds...)
		return nil
	}
}

// NewCommandHandlerRegistry builds the registry.
func NewCommandHandlerRegistry(opts ...HandlerOption) (CommandHandlerRegistry, error) {
	cfg := &handlerRegistryConfig{handlers: map[reflect.Type]CommandHandler{}}
	for _, opt := range opts {
		if err := opt(cfg); err != nil {
			return nil, err
		}
	}
	return &commandHandlerRegistry{
		handlers:                  cfg.handlers,
		middlewares:               cfg.middlewares,
		commandHandlerMiddlewares: cfg.commandHandlerMiddlewares,
	}, nil
}

func (r *commandHandlerRegistry) Handle(ctx context.Context, command HandledCommand) (any, error) {
	t := reflect.TypeOf(command.Dispatched.Command)
	handler, ok := r.handlers[t]
	if !ok {
		return nil, CommandHandlerNotFoundError{CommandType: t.String()}
	}
	for _, mw := range r.commandHandlerMiddlewares {
		handler = mw(handler)
	}
	execution := HandleFunc(func(ctx context.Context, c HandledCommand) (any, error) {
		return handler.Handle(ctx, c.Dispatched.Command)
	})
	for i := len(r.middlewares) - 1; i >= 0; i-- {
		execution = r.middlewares[i](execution)
	}
	return execution(ctx, command)
}
