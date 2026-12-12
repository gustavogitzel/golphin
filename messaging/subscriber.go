package messaging

import (
	"fmt"

	"github.com/gustavogitzel/golphin/backoff"
)

// MessageSubscriber declares how to consume from an endpoint.
type MessageSubscriber interface {
	ID() MessageSubscriberID
	Endpoint() Endpoint
	Workers() int
	StopTimeout() backoff.Backoff
	ProcessTimeout() backoff.Backoff
	PollTimeout() backoff.Backoff
	PollSize() int
	BufferSize() int
	MaxConcurrency() int
	CommitInterval() backoff.Backoff
	IgnoreOrdering() bool
	Handler() MessageConsumerHandler
	ErrorHandlerRegistry() MessageErrorHandlerRegistry
	ClientFactory() MessageConsumerClientFactory
	MessageMiddlewares() []MessageMiddleware
	SubscriberMiddlewares() []SubscriberMiddleware
}

// SubscriberConfig configures a MessageSubscriber.
// Note: the `dispatcher` and `maxThreads` (coroutine thread-pool sizing)
// have no Go equivalent and are intentionally absent — goroutines are cheap and
// concurrency is bounded by MaxConcurrency.
type SubscriberConfig struct {
	ID             MessageSubscriberID
	Endpoint       Endpoint
	Workers        int
	StopTimeout    backoff.Backoff // optional (nil = no timeout)
	ProcessTimeout backoff.Backoff // optional (nil = no timeout)
	PollTimeout    backoff.Backoff
	PollSize       int
	BufferSize     int
	MaxConcurrency int
	CommitInterval backoff.Backoff
	IgnoreOrdering bool

	Handler              MessageConsumerHandler
	ErrorHandlerRegistry MessageErrorHandlerRegistry
	ClientFactory        MessageConsumerClientFactory

	MessageMiddlewares    []MessageMiddleware
	SubscriberMiddlewares []SubscriberMiddleware
}

type subscriber struct {
	cfg SubscriberConfig
}

// NewSubscriber builds a validated MessageSubscriber.
func NewSubscriber(cfg SubscriberConfig) (MessageSubscriber, error) {
	if cfg.Endpoint == "" {
		return nil, fmt.Errorf("endpoint is required")
	}
	if cfg.Workers <= 0 {
		return nil, fmt.Errorf("parameter 'workers' configured for endpoint %s must be greater than 0, actual: %d", cfg.Endpoint, cfg.Workers)
	}
	if cfg.BufferSize <= 0 {
		return nil, fmt.Errorf("parameter 'bufferSize' configured for endpoint %s must be greater than 0, actual: %d", cfg.Endpoint, cfg.BufferSize)
	}
	if cfg.MaxConcurrency <= 0 {
		return nil, fmt.Errorf("parameter 'maxConcurrency' configured for endpoint %s must be greater than 0, actual: %d", cfg.Endpoint, cfg.MaxConcurrency)
	}
	if cfg.PollTimeout == nil {
		return nil, fmt.Errorf("pollTimeout is required")
	}
	if cfg.CommitInterval == nil {
		return nil, fmt.Errorf("commitInterval is required")
	}
	if cfg.Handler == nil {
		return nil, fmt.Errorf("handler is required")
	}
	if cfg.ErrorHandlerRegistry == nil {
		return nil, fmt.Errorf("errorHandlerRegistry is required")
	}
	if cfg.ClientFactory == nil {
		return nil, fmt.Errorf("clientFactory is required")
	}

	s := &subscriber{cfg: cfg}
	if err := cfg.ClientFactory.Policy().Validate(s); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *subscriber) ID() MessageSubscriberID { return s.cfg.ID }
func (s *subscriber) Endpoint() Endpoint      { return s.cfg.Endpoint }
func (s *subscriber) Workers() int            { return s.cfg.Workers }
func (s *subscriber) StopTimeout() backoff.Backoff {
	return s.cfg.StopTimeout
}
func (s *subscriber) ProcessTimeout() backoff.Backoff {
	return s.cfg.ProcessTimeout
}
func (s *subscriber) PollTimeout() backoff.Backoff { return s.cfg.PollTimeout }
func (s *subscriber) PollSize() int                { return s.cfg.PollSize }
func (s *subscriber) BufferSize() int              { return s.cfg.BufferSize }
func (s *subscriber) MaxConcurrency() int          { return s.cfg.MaxConcurrency }
func (s *subscriber) CommitInterval() backoff.Backoff {
	return s.cfg.CommitInterval
}
func (s *subscriber) IgnoreOrdering() bool { return s.cfg.IgnoreOrdering }
func (s *subscriber) Handler() MessageConsumerHandler {
	return s.cfg.Handler
}
func (s *subscriber) ErrorHandlerRegistry() MessageErrorHandlerRegistry {
	return s.cfg.ErrorHandlerRegistry
}
func (s *subscriber) ClientFactory() MessageConsumerClientFactory {
	return s.cfg.ClientFactory
}
func (s *subscriber) MessageMiddlewares() []MessageMiddleware {
	return s.cfg.MessageMiddlewares
}
func (s *subscriber) SubscriberMiddlewares() []SubscriberMiddleware {
	return s.cfg.SubscriberMiddlewares
}
