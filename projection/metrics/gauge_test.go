package metrics

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin/projection"
	"github.com/gustavogitzel/golphin/projection/inmemory"
)

type headProvider struct {
	head int64
	err  error
}

func (h *headProvider) Head(context.Context) (int64, error) { return h.head, h.err }

func TestGaugeProjectionMiddlewareReportsLagAndAge(t *testing.T) {
	m := &recordingMeter{}
	checkpoints := inmemory.NewCheckpointStore()
	now := time.Now().UTC()
	_ = checkpoints.Set(context.Background(), "order-summary", projection.Checkpoint{LastGlobalID: 40, UpdatedAt: now})

	mw := GaugeProjectionMiddleware(m, checkpoints, &headProvider{head: 42})("order-summary")

	n, err := mw(func(context.Context) (int, error) { return 1, nil })(context.Background())
	if err != nil || n != 1 {
		t.Fatalf("next() = (%d, %v), want (1, nil)", n, err)
	}

	lag := m.gauges(lagGauge)
	if len(lag) != 1 || lag[0] != 2 {
		t.Fatalf("lag gauge = %v, want [2]", lag)
	}
	age := m.gauges(checkpointAgeGauge)
	if len(age) != 1 || age[0] < 0 {
		t.Fatalf("age gauge = %v, want non-negative seconds", age)
	}
}

func TestGaugeProjectionMiddlewareHeadErrorKeepsPreviousValue(t *testing.T) {
	m := &recordingMeter{}
	checkpoints := inmemory.NewCheckpointStore()

	mw := GaugeProjectionMiddleware(m, checkpoints, &headProvider{err: errors.New("boom")})("order-summary")

	if _, err := mw(func(context.Context) (int, error) { return 0, nil })(context.Background()); err != nil {
		t.Fatalf("next() error = %v", err)
	}
	if len(m.events) != 0 {
		t.Fatalf("expected no gauge events on head error, got %d", len(m.events))
	}
}

func TestGaugeProjectionMiddlewareZeroUpdatedAtYieldsZeroAge(t *testing.T) {
	m := &recordingMeter{}
	checkpoints := inmemory.NewCheckpointStore() // no checkpoint → zero UpdatedAt

	mw := GaugeProjectionMiddleware(m, checkpoints, &headProvider{head: 0})("order-summary")

	if _, err := mw(func(context.Context) (int, error) { return 0, nil })(context.Background()); err != nil {
		t.Fatalf("next() error = %v", err)
	}

	age := m.gauges(checkpointAgeGauge)
	if len(age) != 1 || age[0] != 0 {
		t.Fatalf("age gauge = %v, want [0]", age)
	}
}
