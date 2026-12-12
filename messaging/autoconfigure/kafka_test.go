package autoconfigure

import (
	"context"
	"testing"

	"github.com/gustavogitzel/golphin/config"
	"github.com/gustavogitzel/golphin/logging"
	"github.com/gustavogitzel/golphin/messaging"
	"github.com/gustavogitzel/golphin/metrics"
)

func namedConfig(name, clientID string) config.NamedConfig {
	return config.NamedConfig{
		Name: name,
		Kafka: &config.KafkaConfig{
			BootstrapServers: []string{"localhost:9092"},
			ClientID:         clientID,
			GroupID:          clientID,
		},
	}
}

func TestNewKafkaWiringBuildsClientFactory(t *testing.T) {
	w, err := NewKafkaWiring([]config.NamedConfig{namedConfig("kafka", "golphin-api")}, logging.Noop, metrics.Noop)
	if err != nil {
		t.Fatalf("NewKafkaWiring() error = %v", err)
	}
	defer w.Close()

	if _, err := w.ConsumerClientFactory("kafka"); err != nil {
		t.Fatalf("ConsumerClientFactory() error = %v", err)
	}
	if _, err := w.Publisher(context.Background(), config.PublisherConfig{Config: "kafka", Endpoint: "commands"}); err != nil {
		t.Fatalf("Publisher() error = %v", err)
	}
}

func TestNewKafkaWiringRequiresName(t *testing.T) {
	cfg := namedConfig("kafka", "x")
	cfg.Name = ""
	if _, err := NewKafkaWiring([]config.NamedConfig{cfg}, logging.Noop, metrics.Noop); err == nil {
		t.Fatal("NewKafkaWiring() without name returned nil error")
	}
}

func TestNewKafkaWiringRequiresBootstrapServers(t *testing.T) {
	cfg := namedConfig("kafka", "x")
	cfg.Kafka.BootstrapServers = nil
	if _, err := NewKafkaWiring([]config.NamedConfig{cfg}, logging.Noop, metrics.Noop); err == nil {
		t.Fatal("NewKafkaWiring() without bootstrap servers returned nil error")
	}
}

func TestNewKafkaWiringRequiresClientID(t *testing.T) {
	cfg := namedConfig("kafka", "x")
	cfg.Kafka.ClientID = ""
	if _, err := NewKafkaWiring([]config.NamedConfig{cfg}, logging.Noop, metrics.Noop); err == nil {
		t.Fatal("NewKafkaWiring() without client id returned nil error")
	}
}

func TestNewKafkaWiringInvalidCacheTTL(t *testing.T) {
	cfg := namedConfig("kafka", "x")
	cfg.EndpointValidation = config.EndpointValidationConfig{Enabled: true, CacheTTL: "not-a-duration"}
	if _, err := NewKafkaWiring([]config.NamedConfig{cfg}, logging.Noop, metrics.Noop); err == nil {
		t.Fatal("NewKafkaWiring() with invalid cache-ttl returned nil error")
	}
}

func TestNewKafkaWiringDedupByName(t *testing.T) {
	w, err := NewKafkaWiring([]config.NamedConfig{
		namedConfig("kafka", "first"),
		namedConfig("kafka", "second"),
	}, logging.Noop, metrics.Noop)
	if err != nil {
		t.Fatalf("NewKafkaWiring() error = %v", err)
	}
	defer w.Close()

	if _, err := w.ConsumerClientFactory("kafka"); err != nil {
		t.Fatalf("ConsumerClientFactory() error = %v", err)
	}
}

func TestNewKafkaWiringUnknownConfig(t *testing.T) {
	w, err := NewKafkaWiring([]config.NamedConfig{namedConfig("kafka", "x")}, logging.Noop, metrics.Noop)
	if err != nil {
		t.Fatalf("NewKafkaWiring() error = %v", err)
	}
	defer w.Close()

	if _, err := w.ConsumerClientFactory("missing"); err == nil {
		t.Fatal("ConsumerClientFactory() for unknown config returned nil error")
	}
	if _, err := w.Publisher(context.Background(), config.PublisherConfig{Config: "missing", Endpoint: "commands"}); err == nil {
		t.Fatal("Publisher() for unknown config returned nil error")
	}
}

func TestPublisherResolvesEndpointsAndStrategy(t *testing.T) {
	w, err := NewKafkaWiring([]config.NamedConfig{namedConfig("kafka", "x")}, logging.Noop, metrics.Noop)
	if err != nil {
		t.Fatalf("NewKafkaWiring() error = %v", err)
	}
	defer w.Close()

	tests := []struct {
		name      string
		cfg       config.PublisherConfig
		wantID    messaging.MessagePublisherID
		wantEnds  []messaging.Endpoint
		wantError bool
	}{
		{
			name:     "direct default single endpoint",
			cfg:      config.PublisherConfig{Config: "kafka", Endpoint: "commands"},
			wantID:   "kafka-commands",
			wantEnds: []messaging.Endpoint{"commands"},
		},
		{
			name:     "direct explicit single endpoint",
			cfg:      config.PublisherConfig{Config: "kafka", Type: "direct", Endpoint: "commands"},
			wantID:   "kafka-commands",
			wantEnds: []messaging.Endpoint{"commands"},
		},
		{
			name:     "fan-out multi endpoint",
			cfg:      config.PublisherConfig{Config: "kafka", Type: "fan-out", Endpoints: []string{"a", "b"}},
			wantID:   "kafka-a,b",
			wantEnds: []messaging.Endpoint{"a", "b"},
		},
		{
			name:     "router multi endpoint",
			cfg:      config.PublisherConfig{Config: "kafka", Type: "router", Endpoints: []string{"a", "b", "c"}},
			wantID:   "kafka-a,b,c",
			wantEnds: []messaging.Endpoint{"a", "b", "c"},
		},
		{
			name:     "endpoints takes precedence over endpoint",
			cfg:      config.PublisherConfig{Config: "kafka", Type: "fan-out", Endpoint: "ignored", Endpoints: []string{"a", "b"}},
			wantID:   "kafka-a,b",
			wantEnds: []messaging.Endpoint{"a", "b"},
		},
		{
			name:      "direct with multiple endpoints",
			cfg:       config.PublisherConfig{Config: "kafka", Type: "direct", Endpoints: []string{"a", "b"}},
			wantError: true,
		},
		{
			name:      "unknown type",
			cfg:       config.PublisherConfig{Config: "kafka", Type: "bogus", Endpoint: "commands"},
			wantError: true,
		},
		{
			name:      "no endpoint",
			cfg:       config.PublisherConfig{Config: "kafka"},
			wantError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pub, err := w.Publisher(context.Background(), tt.cfg)
			if tt.wantError {
				if err == nil {
					t.Fatal("Publisher() returned nil error, want error")
				}
				return
			}
			if err != nil {
				t.Fatalf("Publisher() error = %v", err)
			}
			if pub.ID() != tt.wantID {
				t.Fatalf("Publisher() ID = %q, want %q", pub.ID(), tt.wantID)
			}
			got := pub.Endpoints()
			if len(got) != len(tt.wantEnds) {
				t.Fatalf("Publisher() endpoints = %v, want %v", got, tt.wantEnds)
			}
			for i := range got {
				if got[i] != tt.wantEnds[i] {
					t.Fatalf("Publisher() endpoints = %v, want %v", got, tt.wantEnds)
				}
			}
		})
	}
}

func TestKafkaWiringValidateDisabledNoop(t *testing.T) {
	w, err := NewKafkaWiring([]config.NamedConfig{namedConfig("kafka", "x")}, logging.Noop, metrics.Noop)
	if err != nil {
		t.Fatalf("NewKafkaWiring() error = %v", err)
	}
	defer w.Close()

	if err := w.Validate(context.Background(), "kafka", messaging.Endpoint("any")); err != nil {
		t.Fatalf("Validate() disabled returned error = %v", err)
	}
}
