package autoconfigure

import (
	"context"
	"testing"

	"github.com/gustavogitzel/golphin/config"
	"github.com/gustavogitzel/golphin/logging"
	"github.com/gustavogitzel/golphin/metrics"
)

func TestNewWiringRoutesKafkaBackend(t *testing.T) {
	w, err := NewWiring(context.Background(), []config.NamedConfig{namedConfig("kafka", "golphin-api")}, logging.Noop, metrics.Noop)
	if err != nil {
		t.Fatalf("NewWiring() error = %v", err)
	}
	if w == nil {
		t.Fatal("NewWiring() = nil")
	}
	if _, err := w.ConsumerClientFactory("kafka"); err != nil {
		t.Fatalf("ConsumerClientFactory(kafka) error = %v", err)
	}
	if _, err := w.ConsumerClientFactory("unknown"); err == nil {
		t.Fatal("ConsumerClientFactory(unknown) returned nil error")
	}
}

func TestNewWiringUnknownBackend(t *testing.T) {
	_, err := NewWiring(context.Background(), []config.NamedConfig{{Name: "x"}}, logging.Noop, metrics.Noop)
	if err == nil {
		t.Fatal("NewWiring() with no backend returned nil error")
	}
}
