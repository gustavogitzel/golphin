package autoconfigure

import (
	"context"
	"fmt"

	"github.com/gustavogitzel/golphin/config"
	"github.com/gustavogitzel/golphin/logging"
	"github.com/gustavogitzel/golphin/messaging"
	"github.com/gustavogitzel/golphin/messaging/schemaregistry"
	"github.com/gustavogitzel/golphin/metrics"
)

// CompositeWiring routes the Wiring methods to the concrete backend wiring
// (Kafka or AWS) owning each named config.
type CompositeWiring struct {
	byName  map[string]Wiring
	wirings []Wiring // kept for Close and WithErrorHandlers
}

// Compile-time interface compliance.
var _ Wiring = (*CompositeWiring)(nil)

// NewWiring builds the messaging wiring from named configs, dispatching each
// named config to its backend (kafka or aws). It is the backend-agnostic entry
// point: the application supplies the named configs and receives a single Wiring
// that publishers/subscribers resolve by name.
func NewWiring(ctx context.Context, configs []config.NamedConfig, logger logging.Logger, meter metrics.Meter) (Wiring, error) {
	var kafkaConfigs, awsConfigs []config.NamedConfig
	for _, cfg := range configs {
		if cfg.Name == "" {
			return nil, fmt.Errorf("messaging autoconfigure: named config requires a name")
		}
		switch cfg.Backend() {
		case "kafka":
			kafkaConfigs = append(kafkaConfigs, cfg)
		case "aws":
			awsConfigs = append(awsConfigs, cfg)
		default:
			return nil, fmt.Errorf("messaging autoconfigure: config %q: messaging backend %q not implemented (use kafka or aws)", cfg.Name, cfg.Backend())
		}
	}

	cw := &CompositeWiring{byName: map[string]Wiring{}}
	if len(kafkaConfigs) > 0 {
		kw, err := NewKafkaWiring(kafkaConfigs, logger, meter)
		if err != nil {
			return nil, err
		}
		cw.wirings = append(cw.wirings, kw)
		for _, cfg := range kafkaConfigs {
			cw.byName[cfg.Name] = kw
		}
	}
	if len(awsConfigs) > 0 {
		aw, err := NewAWSWiring(ctx, awsConfigs, logger, meter)
		if err != nil {
			return nil, err
		}
		cw.wirings = append(cw.wirings, aw)
		for _, cfg := range awsConfigs {
			cw.byName[cfg.Name] = aw
		}
	}
	return cw, nil
}

func (c *CompositeWiring) resolve(name string) (Wiring, error) {
	w, ok := c.byName[name]
	if !ok {
		return nil, fmt.Errorf("messaging autoconfigure: unknown named config %q", name)
	}
	return w, nil
}

func (c *CompositeWiring) Publisher(ctx context.Context, cfg config.PublisherConfig) (messaging.MessagePublisher, error) {
	w, err := c.resolve(cfg.Config)
	if err != nil {
		return nil, err
	}
	return w.Publisher(ctx, cfg)
}

func (c *CompositeWiring) Subscriber(configName string, cfg config.SubscriberConfig, handler messaging.MessageConsumerHandler) (messaging.MessageSubscriber, error) {
	w, err := c.resolve(configName)
	if err != nil {
		return nil, err
	}
	return w.Subscriber(configName, cfg, handler)
}

func (c *CompositeWiring) SchemaRegistry(configName string) (schemaregistry.SchemaRegistry, error) {
	w, err := c.resolve(configName)
	if err != nil {
		return nil, err
	}
	return w.SchemaRegistry(configName)
}

func (c *CompositeWiring) ConsumerClientFactory(configName string) (messaging.MessageConsumerClientFactory, error) {
	w, err := c.resolve(configName)
	if err != nil {
		return nil, err
	}
	return w.ConsumerClientFactory(configName)
}

func (c *CompositeWiring) Validate(ctx context.Context, configName string, endpoint messaging.Endpoint) error {
	w, err := c.resolve(configName)
	if err != nil {
		return err
	}
	return w.Validate(ctx, configName, endpoint)
}

func (c *CompositeWiring) WithErrorHandlers(decorators ...func(*messaging.ErrorHandlerRegistryConfig)) Wiring {
	for _, w := range c.wirings {
		w.WithErrorHandlers(decorators...)
	}
	return c
}

func (c *CompositeWiring) Close() error {
	var firstErr error
	for _, w := range c.wirings {
		if err := w.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
