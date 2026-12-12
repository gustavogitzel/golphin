package messaging

import (
	"context"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin/backoff"
)

func validSubscriberConfig() SubscriberConfig {
	client := &stubConsumerClient{}
	factory := &stubConsumerClientFactory{policy: permissivePolicy(), client: client}
	return SubscriberConfig{
		ID:                   "sub",
		Endpoint:             "ep",
		Workers:              1,
		PollTimeout:          backoff.Fixed(10 * time.Millisecond),
		PollSize:             10,
		BufferSize:           10,
		MaxConcurrency:       4,
		CommitInterval:       backoff.Fixed(10 * time.Millisecond),
		Handler:              handlerFunc(func(context.Context, Message) error { return nil }),
		ErrorHandlerRegistry: NewErrorHandlerRegistryConfig().Build(),
		ClientFactory:        factory,
	}
}

func TestNewSubscriber(t *testing.T) {
	if _, err := NewSubscriber(validSubscriberConfig()); err != nil {
		t.Fatalf("NewSubscriber: %v", err)
	}
}

func TestNewSubscriberValidation(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*SubscriberConfig)
	}{
		{"missing endpoint", func(c *SubscriberConfig) { c.Endpoint = "" }},
		{"workers zero", func(c *SubscriberConfig) { c.Workers = 0 }},
		{"bufferSize zero", func(c *SubscriberConfig) { c.BufferSize = 0 }},
		{"maxConcurrency zero", func(c *SubscriberConfig) { c.MaxConcurrency = 0 }},
		{"missing pollTimeout", func(c *SubscriberConfig) { c.PollTimeout = nil }},
		{"missing commitInterval", func(c *SubscriberConfig) { c.CommitInterval = nil }},
		{"missing handler", func(c *SubscriberConfig) { c.Handler = nil }},
		{"missing registry", func(c *SubscriberConfig) { c.ErrorHandlerRegistry = nil }},
		{"missing factory", func(c *SubscriberConfig) { c.ClientFactory = nil }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := validSubscriberConfig()
			tt.mutate(&cfg)
			if _, err := NewSubscriber(cfg); err == nil {
				t.Fatalf("expected error for %s", tt.name)
			}
		})
	}
}

func TestNewSubscriberPolicyValidation(t *testing.T) {
	cfg := validSubscriberConfig()
	cfg.PollSize = 1000 // exceeds MaxPollSize=100
	cfg.ClientFactory = &stubConsumerClientFactory{policy: permissivePolicy(), client: &stubConsumerClient{}}

	if _, err := NewSubscriber(cfg); err == nil {
		t.Fatal("expected policy validation error for pollSize")
	}
}
