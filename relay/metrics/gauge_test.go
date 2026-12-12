package metrics

import (
	"context"
	"errors"
	"testing"

	"github.com/gustavogitzel/golphin/relay"
)

type statsStore struct {
	stats relay.Stats
	err   error
}

func (s *statsStore) Stats(context.Context) (relay.Stats, error) { return s.stats, s.err }

func TestGaugeWorkerMiddlewareReportsStats(t *testing.T) {
	m := &recordingMeter{}
	store := &statsStore{stats: relay.Stats{Size: 7, Lag: 42}}
	mw := GaugeWorkerMiddleware(m, store)

	n, err := mw(func(context.Context) (int, error) { return 1, nil })(context.Background())
	if err != nil || n != 1 {
		t.Fatalf("next() = (%d, %v), want (1, nil)", n, err)
	}

	want := map[string]float64{
		outboxSizeGauge: 7,
		outboxLagGauge:  42,
	}
	got := map[string]float64{}
	for _, e := range m.events {
		if e.kind == "gauge" {
			got[e.name] = e.value
		}
	}
	for name, v := range want {
		if got[name] != v {
			t.Errorf("gauge %q = %v, want %v", name, got[name], v)
		}
	}
}

func TestGaugeWorkerMiddlewareStatsErrorKeepsPreviousValue(t *testing.T) {
	m := &recordingMeter{}
	store := &statsStore{err: errors.New("boom")}
	mw := GaugeWorkerMiddleware(m, store)

	if _, err := mw(func(context.Context) (int, error) { return 0, nil })(context.Background()); err != nil {
		t.Fatalf("next() error = %v", err)
	}
	if len(m.events) != 0 {
		t.Fatalf("expected no gauge events on stats error, got %d", len(m.events))
	}
}
