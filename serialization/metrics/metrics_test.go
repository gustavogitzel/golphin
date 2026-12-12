package metrics

import (
	"context"
	"errors"
	"testing"

	"github.com/gustavogitzel/golphin/metrics"
	"github.com/gustavogitzel/golphin/serialization"
)

type recordingMeter struct {
	counters []string
	timers   []string
}

func (m *recordingMeter) Counter(name, _ string, _ metrics.MetricLabels) metrics.Counter {
	m.counters = append(m.counters, name)
	return metrics.NoopCounter{}
}

func (m *recordingMeter) Gauge(string, string, metrics.MetricLabels) metrics.Gauge {
	return metrics.NoopGauge{}
}

func (m *recordingMeter) Timer(name, _ string, _ metrics.MetricLabels) metrics.Timer {
	m.timers = append(m.timers, name)
	return metrics.NoopTimer{}
}

func TestCountingSerializerMiddlewareSuccess(t *testing.T) {
	meter := &recordingMeter{}
	mw := CountingSerializerMiddleware(meter)

	wrapped := mw(func(_ context.Context, v any) (serialization.SerializedData, error) {
		return serialization.SerializedData{Encoding: serialization.JSON, Provider: serialization.JACKSON}, nil
	})
	if _, err := wrapped(context.Background(), "x"); err != nil {
		t.Fatalf("serialize: %v", err)
	}

	if len(meter.counters) != 2 ||
		meter.counters[0] != serializerTotalCounter ||
		meter.counters[1] != serializerSuccessfulCounter {
		t.Fatalf("counters = %v", meter.counters)
	}
}

func TestCountingSerializerMiddlewareError(t *testing.T) {
	meter := &recordingMeter{}
	mw := CountingSerializerMiddleware(meter)

	wrapped := mw(func(_ context.Context, _ any) (serialization.SerializedData, error) {
		return serialization.SerializedData{}, errors.New("boom")
	})
	if _, err := wrapped(context.Background(), "x"); err == nil {
		t.Fatal("expected error")
	}

	if len(meter.counters) != 2 ||
		meter.counters[0] != serializerTotalCounter ||
		meter.counters[1] != serializerFailedCounter {
		t.Fatalf("counters = %v", meter.counters)
	}
}

func TestTimingSerializerMiddleware(t *testing.T) {
	meter := &recordingMeter{}
	mw := TimingSerializerMiddleware(meter)

	wrapped := mw(func(_ context.Context, _ any) (serialization.SerializedData, error) {
		return serialization.SerializedData{Encoding: serialization.JSON, Provider: serialization.JACKSON}, nil
	})
	if _, err := wrapped(context.Background(), "x"); err != nil {
		t.Fatalf("serialize: %v", err)
	}

	if len(meter.timers) != 1 || meter.timers[0] != serializerTotalTimer {
		t.Fatalf("timers = %v", meter.timers)
	}
}

func TestCountingDeserializerMiddlewareSuccess(t *testing.T) {
	meter := &recordingMeter{}
	mw := CountingDeserializerMiddleware(meter)

	data := serialization.SerializedData{Encoding: serialization.JSON, Provider: serialization.JACKSON}
	wrapped := mw(func(_ context.Context, _ serialization.SerializedData, _ any) error { return nil })
	if err := wrapped(context.Background(), data, new(string)); err != nil {
		t.Fatalf("deserialize: %v", err)
	}

	if len(meter.counters) != 2 ||
		meter.counters[0] != deserializerTotalCounter ||
		meter.counters[1] != deserializerSuccessfulCounter {
		t.Fatalf("counters = %v", meter.counters)
	}
}

func TestCountingDeserializerMiddlewareError(t *testing.T) {
	meter := &recordingMeter{}
	mw := CountingDeserializerMiddleware(meter)

	data := serialization.SerializedData{Encoding: serialization.JSON, Provider: serialization.JACKSON}
	wrapped := mw(func(_ context.Context, _ serialization.SerializedData, _ any) error { return errors.New("boom") })
	if err := wrapped(context.Background(), data, new(string)); err == nil {
		t.Fatal("expected error")
	}

	if len(meter.counters) != 2 ||
		meter.counters[0] != deserializerTotalCounter ||
		meter.counters[1] != deserializerFailedCounter {
		t.Fatalf("counters = %v", meter.counters)
	}
}

func TestTimingDeserializerMiddleware(t *testing.T) {
	meter := &recordingMeter{}
	mw := TimingDeserializerMiddleware(meter)

	data := serialization.SerializedData{Encoding: serialization.JSON, Provider: serialization.JACKSON}
	wrapped := mw(func(_ context.Context, _ serialization.SerializedData, _ any) error { return nil })
	if err := wrapped(context.Background(), data, new(string)); err != nil {
		t.Fatalf("deserialize: %v", err)
	}

	if len(meter.timers) != 1 || meter.timers[0] != deserializerTotalTimer {
		t.Fatalf("timers = %v", meter.timers)
	}
}

func TestCollectionMiddlewares(t *testing.T) {
	meter := &recordingMeter{}

	serMW := CountingCollectionSerializerMiddleware(meter)
	serWrapped := serMW(func(_ context.Context, _ any) (serialization.SerializedData, error) {
		return serialization.SerializedData{Encoding: serialization.JSON, Provider: serialization.JACKSON}, nil
	})
	if _, err := serWrapped(context.Background(), []string{"a"}); err != nil {
		t.Fatalf("serialize collection: %v", err)
	}

	timingSer := TimingCollectionSerializerMiddleware(meter)
	timingWrapped := timingSer(func(_ context.Context, _ any) (serialization.SerializedData, error) {
		return serialization.SerializedData{}, nil
	})
	if _, err := timingWrapped(context.Background(), []string{"a"}); err != nil {
		t.Fatalf("serialize collection: %v", err)
	}

	data := serialization.SerializedData{Encoding: serialization.JSON, Provider: serialization.JACKSON}
	deMW := CountingCollectionDeserializerMiddleware(meter)
	deWrapped := deMW(func(_ context.Context, _ serialization.SerializedData, _ any) error { return nil })
	if err := deWrapped(context.Background(), data, new([]string)); err != nil {
		t.Fatalf("deserialize collection: %v", err)
	}

	timingDe := TimingCollectionDeserializerMiddleware(meter)
	timingDeWrapped := timingDe(func(_ context.Context, _ serialization.SerializedData, _ any) error { return nil })
	if err := timingDeWrapped(context.Background(), data, new([]string)); err != nil {
		t.Fatalf("deserialize collection: %v", err)
	}

	if len(meter.counters) != 4 || len(meter.timers) != 2 {
		t.Fatalf("counters=%v timers=%v", meter.counters, meter.timers)
	}
}
