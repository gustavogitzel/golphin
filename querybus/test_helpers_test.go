package querybus

import "context"

type testQuery struct{}

func newTestQuery() testQuery {
	return testQuery{}
}

type stubDispatcher struct {
	dispatched []DispatchedQuery
	result     any
	err        error
}

func (d *stubDispatcher) Dispatch(_ context.Context, query DispatchedQuery) error {
	d.dispatched = append(d.dispatched, query)
	return d.err
}

func (d *stubDispatcher) DispatchAndReturn(_ context.Context, query DispatchedQuery) (any, error) {
	d.dispatched = append(d.dispatched, query)
	return d.result, d.err
}

type stubHandler struct {
	handled []testQuery
	result  any
	err     error
}

func (h *stubHandler) Handle(_ context.Context, query testQuery) (any, error) {
	h.handled = append(h.handled, query)
	return h.result, h.err
}

type countingDispatcherMiddleware struct {
	calls int
}

func (m *countingDispatcherMiddleware) Wrap(next DispatchFunc) DispatchFunc {
	return func(ctx context.Context, query DispatchedQuery) (any, error) {
		m.calls++
		return next(ctx, query)
	}
}

type countingHandlerMiddleware struct {
	calls int
}

func (m *countingHandlerMiddleware) Wrap(next HandleFunc) HandleFunc {
	return func(ctx context.Context, query HandledQuery) (any, error) {
		m.calls++
		return next(ctx, query)
	}
}
