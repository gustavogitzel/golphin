package autoconfigure

import (
	"testing"
	"time"

	"github.com/gustavogitzel/golphin/backoff"
	"github.com/gustavogitzel/golphin/config"
	"github.com/gustavogitzel/golphin/messaging"
)

func TestBackoffFromConfig(t *testing.T) {
	tests := []struct {
		name    string
		cfg     config.BackoffDelayConfig
		want    backoff.Backoff
		wantErr bool
	}{
		{
			name: "fixed",
			cfg:  config.BackoffDelayConfig{InitialDelay: "100ms", Strategy: "fixed"},
			want: backoff.Fixed(100 * time.Millisecond),
		},
		{
			name: "fibonacci",
			cfg:  config.BackoffDelayConfig{InitialDelay: "1s", MaxDelay: "30s", Strategy: "fibonacci"},
			want: backoff.Fibonacci(time.Second, 30*time.Second),
		},
		{
			name: "linear",
			cfg:  config.BackoffDelayConfig{InitialDelay: "1s", MaxDelay: "10s", Strategy: "linear"},
			want: backoff.Linear(time.Second, 10*time.Second),
		},
		{
			name:    "invalid initial delay",
			cfg:     config.BackoffDelayConfig{InitialDelay: "nope", Strategy: "fixed"},
			wantErr: true,
		},
		{
			name:    "unsupported strategy",
			cfg:     config.BackoffDelayConfig{InitialDelay: "100ms", Strategy: "exponential"},
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := backoffFromConfig(tt.cfg)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("backoffFromConfig() error = nil, want error")
				}
				return
			}
			if err != nil {
				t.Fatalf("backoffFromConfig() error = %v", err)
			}
			if got.InitialDelay() != tt.want.InitialDelay() {
				t.Fatalf("InitialDelay() = %v, want %v", got.InitialDelay(), tt.want.InitialDelay())
			}
			if got.Retrieve(2) != tt.want.Retrieve(2) {
				t.Fatalf("Retrieve(2) = %v, want %v", got.Retrieve(2), tt.want.Retrieve(2))
			}
		})
	}
}

func TestErrorHandlerRegistryConfigDefaultOnly(t *testing.T) {
	registry, err := errorHandlerRegistryConfig([]config.ErrorHandlerConfig{
		{
			OnErrors: []string{"*"},
			Action:   "retry",
			WaitBeforeRetry: &config.BackoffDelayConfig{
				InitialDelay: "100ms",
				Strategy:     "fixed",
			},
		},
	}, nil)
	if err != nil {
		t.Fatalf("errorHandlerRegistryConfig() error = %v", err)
	}
	if registry == nil {
		t.Fatal("errorHandlerRegistryConfig() = nil")
	}
}

func TestErrorHandlerRegistryConfigRejectsPerType(t *testing.T) {
	_, err := errorHandlerRegistryConfig([]config.ErrorHandlerConfig{
		{OnErrors: []string{"github.com/gustavogitzel/golphin/eventstore.EventStoreOptimisticConcurrencyError"}, Action: "ignore"},
	}, nil)
	if err == nil {
		t.Fatal("errorHandlerRegistryConfig() with per-type on-errors returned nil error")
	}
}

func TestErrorHandlerRegistryConfigPublish(t *testing.T) {
	publisher := publisherBuilder(func(config.PublisherConfig) (messaging.MessagePublisher, error) {
		return nil, nil
	})
	registry, err := errorHandlerRegistryConfig([]config.ErrorHandlerConfig{
		{
			Action:  "publish",
			Retries: 3,
			Publish: &config.PublisherConfig{Config: "kafka", Endpoint: "order-commands-worker-dlq"},
		},
	}, publisher)
	if err != nil {
		t.Fatalf("errorHandlerRegistryConfig() error = %v", err)
	}
	if registry == nil {
		t.Fatal("errorHandlerRegistryConfig() = nil")
	}
}

func TestErrorHandlerRegistryConfigPublishRequiresBlock(t *testing.T) {
	_, err := errorHandlerRegistryConfig([]config.ErrorHandlerConfig{
		{Action: "publish"},
	}, publisherBuilder(func(config.PublisherConfig) (messaging.MessagePublisher, error) { return nil, nil }))
	if err == nil {
		t.Fatal("errorHandlerRegistryConfig() with publish and no publish block returned nil error")
	}
}
