package memory

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin/querybus"
)

type testQuery struct{}

func newTestQuery() testQuery {
	return testQuery{}
}

func dispatchedQuery() querybus.DispatchedQuery {
	return querybus.DispatchedQuery{
		Query:        newTestQuery(),
		DispatchedOn: time.Now(),
	}
}

type stubHandlerRegistry struct {
	handled []querybus.HandledQuery
	result  any
	err     error
}

func (r *stubHandlerRegistry) Handle(_ context.Context, query querybus.HandledQuery) (any, error) {
	r.handled = append(r.handled, query)
	return r.result, r.err
}

func TestInMemoryDispatch(t *testing.T) {
	registry := &stubHandlerRegistry{result: "ok"}
	dispatcher := NewInMemoryQueryDispatcher(registry)

	dispatched := dispatchedQuery()
	if err := dispatcher.Dispatch(context.Background(), dispatched); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if len(registry.handled) != 1 {
		t.Fatalf("handler called %d times, want 1", len(registry.handled))
	}
	if got := reflect.TypeOf(registry.handled[0].Dispatched.Query).String(); got != reflect.TypeOf(testQuery{}).String() {
		t.Fatalf("handled query type = %q, want %q", got, reflect.TypeOf(testQuery{}).String())
	}
	if registry.handled[0].HandledOn.IsZero() {
		t.Fatal("HandledOn must be set")
	}
}

func TestInMemoryDispatchAndReturn(t *testing.T) {
	registry := &stubHandlerRegistry{result: "result-42"}
	dispatcher := NewInMemoryQueryDispatcher(registry)

	got, err := dispatcher.DispatchAndReturn(context.Background(), dispatchedQuery())
	if err != nil {
		t.Fatalf("DispatchAndReturn: %v", err)
	}
	if got != "result-42" {
		t.Fatalf("DispatchAndReturn = %v, want result-42", got)
	}
}

func TestInMemoryDispatchPropagatesError(t *testing.T) {
	registry := &stubHandlerRegistry{err: errors.New("boom")}
	dispatcher := NewInMemoryQueryDispatcher(registry)

	err := dispatcher.Dispatch(context.Background(), dispatchedQuery())
	if err == nil || err.Error() != "boom" {
		t.Fatalf("expected handler error to propagate, got %v", err)
	}
}
