// Package messaging abstracts pub/sub infrastructure: publishers, consumers,
// subscribers, middlewares and workers, agnostic of the concrete broker.
package messaging

import (
	"context"
	"fmt"
	"hash/fnv"

	"golang.org/x/sync/errgroup"
)

// MessagePublisher publishes messages to one or more endpoints.
type MessagePublisher interface {
	ID() MessagePublisherID
	Client() MessagePublisherClient
	Endpoints() []Endpoint
	Publish(ctx context.Context, msg Message) error
}

// MessagePublisherClient is the broker-specific publish port.
type MessagePublisherClient interface {
	Policy() MessagePublisherClientPolicy
	Publish(ctx context.Context, msg Message, endpoint Endpoint) error
	Close() error
}

// MessagePublisherClientPolicy declares the capabilities of a publish client.
type MessagePublisherClientPolicy struct {
	MaxHeadersSupported int
}

type strategyKind int

const (
	strategyDirect strategyKind = iota
	strategyFanOut
	strategyRouter
)

// PublisherStrategy selects how a publisher routes messages to endpoints.
type PublisherStrategy struct {
	kind      strategyKind
	endpoints []Endpoint
}

// Direct publishes to a single endpoint.
func Direct(endpoint Endpoint) PublisherStrategy {
	return PublisherStrategy{kind: strategyDirect, endpoints: []Endpoint{endpoint}}
}

// FanOut publishes to every endpoint concurrently.
func FanOut(endpoints ...Endpoint) PublisherStrategy {
	return PublisherStrategy{kind: strategyFanOut, endpoints: endpoints}
}

// Router publishes to one endpoint selected by hashing the message key.
func Router(endpoints ...Endpoint) PublisherStrategy {
	return PublisherStrategy{kind: strategyRouter, endpoints: endpoints}
}

// PublisherOption configures a MessagePublisher.
type PublisherOption func(*publisherOptions)

type publisherOptions struct {
	messageMiddlewares []MessageMiddleware
	publishMiddlewares []PublisherMiddleware
}

// WithMessageMiddleware appends a message middleware.
func WithMessageMiddleware(m MessageMiddleware) PublisherOption {
	return func(o *publisherOptions) {
		o.messageMiddlewares = append(o.messageMiddlewares, m)
	}
}

// WithPublisherMiddleware appends a publish middleware.
func WithPublisherMiddleware(m PublisherMiddleware) PublisherOption {
	return func(o *publisherOptions) {
		o.publishMiddlewares = append(o.publishMiddlewares, m)
	}
}

type publisher struct {
	id        MessagePublisherID
	client    MessagePublisherClient
	endpoints []Endpoint
	strategy  strategyKind
	messageMW []MessageMiddleware
	publishMW []PublisherMiddleware
}

// NewPublisher builds a MessagePublisher from a client and a strategy.
func NewPublisher(id MessagePublisherID, client MessagePublisherClient, strategy PublisherStrategy, opts ...PublisherOption) (MessagePublisher, error) {
	if client == nil {
		return nil, fmt.Errorf("publisher client is required")
	}
	if err := validateStrategy(strategy); err != nil {
		return nil, err
	}
	o := publisherOptions{}
	for _, opt := range opts {
		opt(&o)
	}
	return &publisher{
		id:        id,
		client:    client,
		endpoints: strategy.endpoints,
		strategy:  strategy.kind,
		messageMW: o.messageMiddlewares,
		publishMW: o.publishMiddlewares,
	}, nil
}

func validateStrategy(s PublisherStrategy) error {
	if s.kind == strategyDirect {
		if len(s.endpoints) != 1 {
			return fmt.Errorf("direct strategy requires exactly one endpoint")
		}
		return nil
	}
	if len(s.endpoints) == 0 {
		return fmt.Errorf("at least one endpoint must be defined")
	}
	seen := make(map[Endpoint]int, len(s.endpoints))
	for _, e := range s.endpoints {
		seen[e]++
		if seen[e] > 1 {
			return fmt.Errorf("endpoint %s is duplicated across %d in message publisher endpoints", e, seen[e])
		}
	}
	return nil
}

func (p *publisher) ID() MessagePublisherID { return p.id }
func (p *publisher) Client() MessagePublisherClient {
	return p.client
}
func (p *publisher) Endpoints() []Endpoint { return p.endpoints }

func (p *publisher) Publish(ctx context.Context, msg Message) error {
	switch p.strategy {
	case strategyDirect:
		return p.publish(ctx, p.endpoints[0], msg)
	case strategyFanOut:
		var g errgroup.Group
		for _, endpoint := range p.endpoints {
			endpoint := endpoint
			g.Go(func() error { return p.publish(ctx, endpoint, msg) })
		}
		return g.Wait()
	case strategyRouter:
		endpoint := p.route(msg)
		return p.publish(ctx, endpoint, msg)
	default:
		return fmt.Errorf("unknown publisher strategy")
	}
}

func (p *publisher) route(msg Message) Endpoint {
	if len(p.endpoints) == 1 {
		return p.endpoints[0]
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(msg.Ref.Key()))
	return p.endpoints[int(h.Sum32()%uint32(len(p.endpoints)))]
}

// publish decorates the message (message middlewares) and wraps the client
// publish (publish middlewares).
func (p *publisher) publish(ctx context.Context, endpoint Endpoint, msg Message) error {
	execution := PublishFunc(func(ctx context.Context, id MessagePublisherID, endpoint Endpoint, msg Message) error {
		decorated, err := p.decorateMessage(ctx, endpoint, msg)
		if err != nil {
			return err
		}
		return p.client.Publish(ctx, decorated, endpoint)
	})
	for i := len(p.publishMW) - 1; i >= 0; i-- {
		execution = p.publishMW[i](execution)
	}
	return execution(ctx, p.id, endpoint, msg)
}

func (p *publisher) decorateMessage(ctx context.Context, endpoint Endpoint, msg Message) (Message, error) {
	execution := MessageFunc(func(ctx context.Context, endpoint Endpoint, msg Message) (Message, error) {
		return msg, nil
	})
	for i := len(p.messageMW) - 1; i >= 0; i-- {
		execution = p.messageMW[i](execution)
	}
	return execution(ctx, endpoint, msg)
}
