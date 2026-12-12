package mutex

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/commandbus"
	golphinmutex "github.com/gustavogitzel/golphin/mutex"
)

type testAggregateID string

func (id testAggregateID) String() string { return string(id) }

type testCommand struct {
	id testAggregateID
}

func (c testCommand) AggregateID() golphin.AggregateID { return c.id }
func (c testCommand) CommandID() commandbus.CommandID  { return "cmd-1" }
func (c testCommand) CreatedOn() time.Time             { return time.Now() }
func (c testCommand) Metadata() map[string]string      { return nil }

type fakeLock struct {
	locked   []golphinmutex.ResourceKey
	released []golphinmutex.ResourceKey
	lockErr  error
}

func (f *fakeLock) Lock(_ context.Context, key golphinmutex.ResourceKey, _ time.Duration) (golphinmutex.LockResult, error) {
	f.locked = append(f.locked, key)
	if f.lockErr != nil {
		return nil, f.lockErr
	}
	return "token", nil
}

func (f *fakeLock) Release(_ context.Context, key golphinmutex.ResourceKey, _ golphinmutex.LockResult) error {
	f.released = append(f.released, key)
	return nil
}

type mutexHandler struct {
	called int
	config commandbus.MutexHandlerConfig
}

func (h *mutexHandler) Handle(_ context.Context, _ commandbus.Command) (any, error) {
	h.called++
	return "ok", nil
}

func (h *mutexHandler) MutexConfig() commandbus.MutexHandlerConfig { return h.config }

type plainHandler struct{ called int }

func (h *plainHandler) Handle(_ context.Context, _ commandbus.Command) (any, error) {
	h.called++
	return "ok", nil
}

// genericMutexHandler implements the type-safe commandbus.Handler[testCommand]
// and the MutexCommandHandler marker, exercising AsHandler.
type genericMutexHandler struct {
	config commandbus.MutexHandlerConfig
}

func (h *genericMutexHandler) Handle(_ context.Context, _ testCommand) (any, error) {
	return "ok", nil
}

func (h *genericMutexHandler) MutexConfig() commandbus.MutexHandlerConfig { return h.config }

// genericPlainHandler implements commandbus.Handler[testCommand] without the
// mutex marker.
type genericPlainHandler struct{}

func (h *genericPlainHandler) Handle(_ context.Context, _ testCommand) (any, error) {
	return "ok", nil
}

func newMiddleware(lock golphinmutex.Lock) commandbus.CommandHandlerMiddleware {
	m, err := golphinmutex.NewMutex(golphinmutex.MutexConfig{Lock: lock})
	if err != nil {
		panic(err)
	}
	return NewMutexCommandHandlerMiddleware(m, stubAggregateRegistry{})
}

type stubAggregateRegistry struct{}

func (stubAggregateRegistry) FindByAggregateID(id golphin.AggregateID) (golphin.AggregateMetadata, error) {
	return golphin.AggregateMetadata{Name: "order"}, nil
}

func TestMiddlewarePassesThroughNonMutexHandler(t *testing.T) {
	mw := newMiddleware(&fakeLock{})
	plain := &plainHandler{}
	got := mw(plain)

	if got.(*plainHandler) != plain {
		t.Fatal("middleware should return the handler unchanged when it is not a MutexCommandHandler")
	}
}

func TestMiddlewareLocksAroundMutexHandler(t *testing.T) {
	fh := &fakeLock{}
	mh := &mutexHandler{config: commandbus.MutexHandlerConfig{TTL: time.Second}}
	mw := newMiddleware(fh)

	res, err := mw(mh).Handle(context.Background(), testCommand{id: "order-1"})
	if err != nil {
		t.Fatalf("Handle() error = %v", err)
	}
	if res != "ok" {
		t.Fatalf("Handle() result = %v, want \"ok\"", res)
	}
	if mh.called != 1 {
		t.Fatalf("handler called %d times, want 1", mh.called)
	}
	if len(fh.locked) != 1 || len(fh.released) != 1 {
		t.Fatalf("lock/release = %d/%d, want 1/1", len(fh.locked), len(fh.released))
	}
	if fh.locked[0].ID != "order-1" || fh.locked[0].Type != "order" {
		t.Fatalf("resource key = %+v, want id=order-1 type=order", fh.locked[0])
	}
}

func TestMiddlewareContinuesOnUnexpectedError(t *testing.T) {
	fh := &fakeLock{lockErr: golphinmutex.UnexpectedError{Message: "redis down"}}
	mh := &mutexHandler{config: commandbus.MutexHandlerConfig{TTL: time.Second, ContinueWithUnexpectedError: true}}
	mw := newMiddleware(fh)

	res, err := mw(mh).Handle(context.Background(), testCommand{id: "order-1"})
	if err != nil {
		t.Fatalf("Handle() error = %v, want nil (continue on unexpected)", err)
	}
	if res != "ok" {
		t.Fatalf("Handle() result = %v, want \"ok\"", res)
	}
	if mh.called != 1 {
		t.Fatalf("handler called %d times, want 1 (executed without lock)", mh.called)
	}
	if len(fh.locked) != 1 || len(fh.released) != 0 {
		t.Fatalf("lock/release = %d/%d, want 1/0", len(fh.locked), len(fh.released))
	}
}

func TestMiddlewarePropagatesUnexpectedError(t *testing.T) {
	fh := &fakeLock{lockErr: golphinmutex.UnexpectedError{Message: "redis down"}}
	mh := &mutexHandler{config: commandbus.MutexHandlerConfig{TTL: time.Second, ContinueWithUnexpectedError: false}}
	mw := newMiddleware(fh)

	_, err := mw(mh).Handle(context.Background(), testCommand{id: "order-1"})
	if err == nil {
		t.Fatal("Handle() error = nil, want UnexpectedError")
	}
	var unexpected golphinmutex.UnexpectedError
	if !errors.As(err, &unexpected) {
		t.Fatalf("Handle() error = %T, want UnexpectedError", err)
	}
	if mh.called != 0 {
		t.Fatalf("handler called %d times, want 0", mh.called)
	}
}

func TestAsHandlerPreservesMutexConfig(t *testing.T) {
	mh := &genericMutexHandler{config: commandbus.MutexHandlerConfig{TTL: time.Second, ContinueWithUnexpectedError: true}}

	got := commandbus.AsHandler[testCommand](mh)
	mh2, ok := got.(commandbus.MutexCommandHandler)
	if !ok {
		t.Fatal("AsHandler lost the MutexCommandHandler marker")
	}
	if mh2.MutexConfig().TTL != time.Second || !mh2.MutexConfig().ContinueWithUnexpectedError {
		t.Fatalf("MutexHandlerConfig not preserved: %+v", mh2.MutexConfig())
	}

	// A non-mutex handler is adapted without the marker.
	plain := &genericPlainHandler{}
	if _, ok := commandbus.AsHandler[testCommand](plain).(commandbus.MutexCommandHandler); ok {
		t.Fatal("AsHandler should not add the marker to a non-mutex handler")
	}
}
