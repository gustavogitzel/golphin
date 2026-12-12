package autoconfigure

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/gustavogitzel/golphin/config"
	"github.com/gustavogitzel/golphin/logging"
	"github.com/gustavogitzel/golphin/metrics"
	"github.com/gustavogitzel/golphin/querybus"
)

type findOrderQuery struct{}

type findCustomerQuery struct{}

type findOrderHandler struct{}

func (findOrderHandler) Handle(_ context.Context, _ findOrderQuery) (any, error) {
	return "order", nil
}

type findCustomerHandler struct{}

func (findCustomerHandler) Handle(_ context.Context, _ findCustomerQuery) (any, error) {
	return "customer", nil
}

func newTestHandlers() querybus.QueryHandlerRegistry {
	handlers, err := querybus.NewQueryHandlerRegistry(
		querybus.WithHandler[findOrderQuery](findOrderHandler{}),
		querybus.WithHandler[findCustomerQuery](findCustomerHandler{}),
	)
	if err != nil {
		panic(err)
	}
	return handlers
}

func TestNewQueryBusEmptyConfigUsesDefaultDispatcher(t *testing.T) {
	bus, err := NewQueryBus(newTestHandlers(), config.QueryBusConfig{}, logging.Noop, metrics.Noop)
	if err != nil {
		t.Fatalf("NewQueryBus: %v", err)
	}

	got, err := bus.DispatchAndReturn(context.Background(), findOrderQuery{})
	if err != nil {
		t.Fatalf("DispatchAndReturn: %v", err)
	}
	if got != "order" {
		t.Fatalf("DispatchAndReturn = %v, want order", got)
	}
}

func TestNewQueryBusRoutesListedQueryTypes(t *testing.T) {
	cfg := config.QueryBusConfig{
		InMemory: config.QueryInMemoryConfig{
			Dispatchers: []config.QueryDispatcherConfig{
				{QueryTypes: []string{reflect.TypeOf(findOrderQuery{}).String()}},
			},
		},
	}
	bus, err := NewQueryBus(newTestHandlers(), cfg, logging.Noop, metrics.Noop)
	if err != nil {
		t.Fatalf("NewQueryBus: %v", err)
	}

	got, err := bus.DispatchAndReturn(context.Background(), findOrderQuery{})
	if err != nil {
		t.Fatalf("DispatchAndReturn: %v", err)
	}
	if got != "order" {
		t.Fatalf("DispatchAndReturn = %v, want order", got)
	}
}

func TestNewQueryBusUnlistedQueryTypeNotFound(t *testing.T) {
	cfg := config.QueryBusConfig{
		InMemory: config.QueryInMemoryConfig{
			Dispatchers: []config.QueryDispatcherConfig{
				{QueryTypes: []string{reflect.TypeOf(findOrderQuery{}).String()}},
			},
		},
	}
	bus, err := NewQueryBus(newTestHandlers(), cfg, logging.Noop, metrics.Noop)
	if err != nil {
		t.Fatalf("NewQueryBus: %v", err)
	}

	_, err = bus.DispatchAndReturn(context.Background(), findCustomerQuery{})
	if err == nil {
		t.Fatal("DispatchAndReturn for unlisted query type must fail")
	}
	var notFound querybus.QueryDispatcherNotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("expected QueryDispatcherNotFoundError, got %v", err)
	}
}

func TestNewQueryBusEmptyQueryTypesFallsBackToDefault(t *testing.T) {
	cfg := config.QueryBusConfig{
		InMemory: config.QueryInMemoryConfig{
			Dispatchers: []config.QueryDispatcherConfig{
				{QueryTypes: nil},
			},
		},
	}
	bus, err := NewQueryBus(newTestHandlers(), cfg, logging.Noop, metrics.Noop)
	if err != nil {
		t.Fatalf("NewQueryBus: %v", err)
	}

	got, err := bus.DispatchAndReturn(context.Background(), findOrderQuery{})
	if err != nil {
		t.Fatalf("DispatchAndReturn: %v", err)
	}
	if got != "order" {
		t.Fatalf("DispatchAndReturn = %v, want order", got)
	}
}
