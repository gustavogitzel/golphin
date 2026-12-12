package metrics

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin/backoff"
	"github.com/gustavogitzel/golphin/messaging"
	"github.com/gustavogitzel/golphin/metrics"
)

// --- recording meter ---

type meterEvent struct {
	kind   string // "counter", "gauge", "timer"
	name   string
	labels metrics.MetricLabels
	value  float64
	inc    bool
	dec    bool
}

type recordingMeter struct {
	events []meterEvent
}

func (m *recordingMeter) Counter(name, _ string, labels metrics.MetricLabels) metrics.Counter {
	return &recordingCounter{m: m, name: name, labels: labels}
}
func (m *recordingMeter) Gauge(name, _ string, labels metrics.MetricLabels) metrics.Gauge {
	return &recordingGauge{m: m, name: name, labels: labels}
}
func (m *recordingMeter) Timer(name, _ string, labels metrics.MetricLabels) metrics.Timer {
	return &recordingTimer{m: m, name: name, labels: labels}
}

type recordingCounter struct {
	m      *recordingMeter
	name   string
	labels metrics.MetricLabels
}

func (c *recordingCounter) Inc() {
	c.m.events = append(c.m.events, meterEvent{kind: "counter", name: c.name, labels: c.labels, value: 1})
}
func (c *recordingCounter) Add(v float64) {
	c.m.events = append(c.m.events, meterEvent{kind: "counter", name: c.name, labels: c.labels, value: v})
}

type recordingGauge struct {
	m      *recordingMeter
	name   string
	labels metrics.MetricLabels
}

func (g *recordingGauge) Set(v float64) {
	g.m.events = append(g.m.events, meterEvent{kind: "gauge", name: g.name, labels: g.labels, value: v})
}
func (g *recordingGauge) Inc() {
	g.m.events = append(g.m.events, meterEvent{kind: "gauge", name: g.name, labels: g.labels, inc: true})
}
func (g *recordingGauge) Dec() {
	g.m.events = append(g.m.events, meterEvent{kind: "gauge", name: g.name, labels: g.labels, dec: true})
}

type recordingTimer struct {
	m      *recordingMeter
	name   string
	labels metrics.MetricLabels
}

func (t *recordingTimer) Record(time.Duration) {
	t.m.events = append(t.m.events, meterEvent{kind: "timer", name: t.name, labels: t.labels})
}

func (m *recordingMeter) names(kind string) []string {
	var out []string
	for _, e := range m.events {
		if e.kind == kind {
			out = append(out, e.name)
		}
	}
	return out
}

func contains(names []string, want string) bool {
	for _, n := range names {
		if n == want {
			return true
		}
	}
	return false
}

func labelValue(labels metrics.MetricLabels, name string) string {
	for _, l := range labels.Labels() {
		if l.Name == name {
			return l.Value
		}
	}
	return ""
}

// --- subscriber stub ---

type stubHandler struct{ err error }

func (h stubHandler) Handle(context.Context, messaging.Message) error { return h.err }

type stubSubscriber struct {
	endpoint messaging.Endpoint
	registry messaging.MessageErrorHandlerRegistry
	pollSize int
	buffer   int
	maxConc  int
}

func (s *stubSubscriber) ID() messaging.MessageSubscriberID         { return "sub" }
func (s *stubSubscriber) Endpoint() messaging.Endpoint              { return s.endpoint }
func (s *stubSubscriber) Workers() int                              { return 1 }
func (s *stubSubscriber) StopTimeout() backoff.Backoff              { return nil }
func (s *stubSubscriber) ProcessTimeout() backoff.Backoff           { return nil }
func (s *stubSubscriber) PollTimeout() backoff.Backoff              { return backoff.Fixed(time.Millisecond) }
func (s *stubSubscriber) PollSize() int                             { return s.pollSize }
func (s *stubSubscriber) BufferSize() int                           { return s.buffer }
func (s *stubSubscriber) MaxConcurrency() int                       { return s.maxConc }
func (s *stubSubscriber) CommitInterval() backoff.Backoff           { return backoff.Fixed(time.Millisecond) }
func (s *stubSubscriber) IgnoreOrdering() bool                      { return false }
func (s *stubSubscriber) Handler() messaging.MessageConsumerHandler { return stubHandler{} }
func (s *stubSubscriber) ErrorHandlerRegistry() messaging.MessageErrorHandlerRegistry {
	return s.registry
}
func (s *stubSubscriber) ClientFactory() messaging.MessageConsumerClientFactory { return nil }
func (s *stubSubscriber) MessageMiddlewares() []messaging.MessageMiddleware     { return nil }
func (s *stubSubscriber) SubscriberMiddlewares() []messaging.SubscriberMiddleware {
	return nil
}

func newStubSubscriber() *stubSubscriber {
	return &stubSubscriber{
		endpoint: "ep",
		pollSize: 10,
		buffer:   5,
		maxConc:  4,
		registry: messaging.NewErrorHandlerRegistryConfig().Build(),
	}
}

func workerContext(s messaging.MessageSubscriber) messaging.WorkerContext {
	return messaging.WorkerContext{Subscriber: s, WorkerID: "w1"}
}

func testMessage() messaging.Message {
	return messaging.Message{
		Ref:       messaging.NewSimpleMessageReference("1", "k"),
		Payload:   []byte("p"),
		Headers:   messaging.NewMessageHeaders(),
		Timestamp: time.Now(),
	}
}

// --- endpoint validator ---

func TestCountingEndpointValidatorMiddlewareSuccess(t *testing.T) {
	meter := &recordingMeter{}
	mw := CountingEndpointValidatorMiddleware(meter)

	wrapped := mw(func(context.Context, messaging.Endpoint) error { return nil })
	if err := wrapped(context.Background(), "ep"); err != nil {
		t.Fatalf("validate: %v", err)
	}

	names := meter.names("counter")
	if !contains(names, validateTotalCounter) || !contains(names, validateSuccessfulCounter) {
		t.Fatalf("counters = %v, want total and successful", names)
	}
	if contains(names, validateFailedCounter) {
		t.Fatalf("counters = %v, must not contain failed", names)
	}
}

func TestCountingEndpointValidatorMiddlewareFailed(t *testing.T) {
	meter := &recordingMeter{}
	mw := CountingEndpointValidatorMiddleware(meter)

	wrapped := mw(func(context.Context, messaging.Endpoint) error { return errors.New("boom") })
	if err := wrapped(context.Background(), "ep"); err == nil {
		t.Fatal("expected error")
	}

	names := meter.names("counter")
	if !contains(names, validateTotalCounter) || !contains(names, validateFailedCounter) {
		t.Fatalf("counters = %v, want total and failed", names)
	}
}

func TestTimingEndpointValidatorMiddleware(t *testing.T) {
	meter := &recordingMeter{}
	mw := TimingEndpointValidatorMiddleware(meter)

	wrapped := mw(func(context.Context, messaging.Endpoint) error { return nil })
	if err := wrapped(context.Background(), "ep"); err != nil {
		t.Fatalf("validate: %v", err)
	}

	if !contains(meter.names("timer"), validateTotalTimer) {
		t.Fatalf("timers = %v, want %s", meter.names("timer"), validateTotalTimer)
	}
}

// --- publisher ---

func TestCountingPublisherMiddlewareSuccess(t *testing.T) {
	meter := &recordingMeter{}
	mw := CountingPublisherMiddleware(meter)

	wrapped := mw(func(_ context.Context, _ messaging.MessagePublisherID, _ messaging.Endpoint, _ messaging.Message) error {
		return nil
	})
	if err := wrapped(context.Background(), "pub", "ep", testMessage()); err != nil {
		t.Fatalf("publish: %v", err)
	}

	names := meter.names("counter")
	if !contains(names, publisherTotalCounter) || !contains(names, publisherSuccessfulCounter) {
		t.Fatalf("counters = %v, want total and successful", names)
	}
}

func TestCountingPublisherMiddlewareFailed(t *testing.T) {
	meter := &recordingMeter{}
	mw := CountingPublisherMiddleware(meter)

	wrapped := mw(func(_ context.Context, _ messaging.MessagePublisherID, _ messaging.Endpoint, _ messaging.Message) error {
		return errors.New("boom")
	})
	if err := wrapped(context.Background(), "pub", "ep", testMessage()); err == nil {
		t.Fatal("expected error")
	}

	names := meter.names("counter")
	if !contains(names, publisherTotalCounter) || !contains(names, publisherFailedCounter) {
		t.Fatalf("counters = %v, want total and failed", names)
	}
}

// --- subscriber counters ---

func TestCountingSubscriberMiddlewarePollEmpty(t *testing.T) {
	meter := &recordingMeter{}
	mw := CountingSubscriberMiddleware(meter)
	s := newStubSubscriber()

	wrapped := mw.Poll(func(context.Context, messaging.WorkerContext) ([]messaging.Message, error) {
		return nil, nil
	})
	if _, err := wrapped(context.Background(), workerContext(s)); err != nil {
		t.Fatalf("poll: %v", err)
	}

	names := meter.names("counter")
	if !contains(names, pollBatchEmptyCounter) || !contains(names, pollBatchTotalCounter) {
		t.Fatalf("counters = %v, want empty and total", names)
	}
}

func TestCountingSubscriberMiddlewarePollMessages(t *testing.T) {
	meter := &recordingMeter{}
	mw := CountingSubscriberMiddleware(meter)
	s := newStubSubscriber()

	wrapped := mw.Poll(func(context.Context, messaging.WorkerContext) ([]messaging.Message, error) {
		return []messaging.Message{testMessage()}, nil
	})
	if _, err := wrapped(context.Background(), workerContext(s)); err != nil {
		t.Fatalf("poll: %v", err)
	}

	names := meter.names("counter")
	if !contains(names, pollBatchSuccessfulCounter) || !contains(names, pollMessageSuccessfulCounter) {
		t.Fatalf("counters = %v, want batch and message successful", names)
	}
}

func TestCountingSubscriberMiddlewareProcessingSuccess(t *testing.T) {
	meter := &recordingMeter{}
	mw := CountingSubscriberMiddleware(meter)
	s := newStubSubscriber()

	wrapped := mw.Processing(func(context.Context, messaging.WorkerContext, messaging.Message, messaging.MessageErrorCounter) error {
		return nil
	})
	if err := wrapped(context.Background(), workerContext(s), testMessage(), messaging.NewMessageErrorCounter()); err != nil {
		t.Fatalf("processing: %v", err)
	}

	names := meter.names("counter")
	if !contains(names, processingMessageTotalCounter) || !contains(names, processingMessageSuccessfulCounter) {
		t.Fatalf("counters = %v, want total and successful", names)
	}
}

func TestCountingSubscriberMiddlewareProcessingFailed(t *testing.T) {
	meter := &recordingMeter{}
	mw := CountingSubscriberMiddleware(meter)
	s := newStubSubscriber()

	wrapped := mw.Processing(func(context.Context, messaging.WorkerContext, messaging.Message, messaging.MessageErrorCounter) error {
		return errors.New("boom")
	})
	if err := wrapped(context.Background(), workerContext(s), testMessage(), messaging.NewMessageErrorCounter()); err == nil {
		t.Fatal("expected error")
	}

	names := meter.names("counter")
	if !contains(names, processingMessageTotalCounter) || !contains(names, processingMessageFailedCounter) {
		t.Fatalf("counters = %v, want total and failed", names)
	}
}

func TestCountingSubscriberMiddlewarePollFailed(t *testing.T) {
	meter := &recordingMeter{}
	mw := CountingSubscriberMiddleware(meter)
	s := newStubSubscriber()

	wrapped := mw.Poll(func(context.Context, messaging.WorkerContext) ([]messaging.Message, error) {
		return nil, errors.New("boom")
	})
	if _, err := wrapped(context.Background(), workerContext(s)); err == nil {
		t.Fatal("expected error")
	}

	names := meter.names("counter")
	if !contains(names, pollBatchFailedCounter) || !contains(names, pollBatchTotalCounter) {
		t.Fatalf("counters = %v, want failed and total", names)
	}
}

func TestCountingSubscriberMiddlewareCommitSuccess(t *testing.T) {
	meter := &recordingMeter{}
	mw := CountingSubscriberMiddleware(meter)
	s := newStubSubscriber()

	refs := []messaging.MessageReference{
		messaging.NewSimpleMessageReference("1", "k"),
		messaging.NewSimpleMessageReference("2", "k"),
	}
	wrapped := mw.Commit(func(context.Context, messaging.WorkerContext, []messaging.MessageReference) (messaging.MessageBatchResult, error) {
		return messaging.MessageBatchResult{
			Successful: refs[:1],
			Failed:     []messaging.MessageError{{Ref: refs[1], Err: errors.New("boom")}},
		}, nil
	})
	if _, err := wrapped(context.Background(), workerContext(s), refs); err != nil {
		t.Fatalf("commit: %v", err)
	}

	names := meter.names("counter")
	if !contains(names, commitMessageSuccessfulCounter) ||
		!contains(names, commitMessageFailedCounter) ||
		!contains(names, commitMessageTotalCounter) {
		t.Fatalf("counters = %v, want successful/failed/total", names)
	}
}

func TestCountingSubscriberMiddlewareCommitFailed(t *testing.T) {
	meter := &recordingMeter{}
	mw := CountingSubscriberMiddleware(meter)
	s := newStubSubscriber()

	wrapped := mw.Commit(func(context.Context, messaging.WorkerContext, []messaging.MessageReference) (messaging.MessageBatchResult, error) {
		return messaging.MessageBatchResult{}, errors.New("boom")
	})
	if _, err := wrapped(context.Background(), workerContext(s), nil); err == nil {
		t.Fatal("expected error")
	}

	names := meter.names("counter")
	if !contains(names, commitMessageFailedCounter) || !contains(names, commitMessageTotalCounter) {
		t.Fatalf("counters = %v, want failed and total", names)
	}
	if contains(names, commitMessageSuccessfulCounter) {
		t.Fatalf("counters = %v, must not contain successful", names)
	}
}

func TestTimingPublisherMiddleware(t *testing.T) {
	meter := &recordingMeter{}
	mw := TimingPublisherMiddleware(meter)

	wrapped := mw(func(_ context.Context, _ messaging.MessagePublisherID, _ messaging.Endpoint, _ messaging.Message) error {
		return nil
	})
	if err := wrapped(context.Background(), "pub", "ep", testMessage()); err != nil {
		t.Fatalf("publish: %v", err)
	}

	names := meter.names("timer")
	if !contains(names, publisherDelayTimer) || !contains(names, publisherTotalTimer) {
		t.Fatalf("timers = %v, want delay and total", names)
	}
}

func TestTimingSubscriberMiddleware(t *testing.T) {
	meter := &recordingMeter{}
	mw := TimingSubscriberMiddleware(meter)
	s := newStubSubscriber()

	poll := mw.Poll(func(context.Context, messaging.WorkerContext) ([]messaging.Message, error) {
		return []messaging.Message{testMessage()}, nil
	})
	if _, err := poll(context.Background(), workerContext(s)); err != nil {
		t.Fatalf("poll: %v", err)
	}

	commit := mw.Commit(func(context.Context, messaging.WorkerContext, []messaging.MessageReference) (messaging.MessageBatchResult, error) {
		return messaging.MessageBatchResult{}, nil
	})
	if _, err := commit(context.Background(), workerContext(s), nil); err != nil {
		t.Fatalf("commit: %v", err)
	}

	process := mw.Processing(func(context.Context, messaging.WorkerContext, messaging.Message, messaging.MessageErrorCounter) error {
		return nil
	})
	if err := process(context.Background(), workerContext(s), testMessage(), messaging.NewMessageErrorCounter()); err != nil {
		t.Fatalf("process: %v", err)
	}

	names := meter.names("timer")
	for _, want := range []string{pollBatchTotalTimer, pollMessageDelayTimer, commitMessageTotalTimer, processingMessageDelayTimer, processingMessageTotalTimer} {
		if !contains(names, want) {
			t.Fatalf("timers = %v, want %s", names, want)
		}
	}
}

func TestGaugingSubscriberMiddlewarePollUsage(t *testing.T) {
	meter := &recordingMeter{}
	mw := GaugingSubscriberMiddleware(meter)
	s := newStubSubscriber()

	poll := mw.Poll(func(context.Context, messaging.WorkerContext) ([]messaging.Message, error) {
		return []messaging.Message{testMessage()}, nil
	})
	if _, err := poll(context.Background(), workerContext(s)); err != nil {
		t.Fatalf("poll: %v", err)
	}

	for _, e := range meter.events {
		if e.kind == "gauge" && e.name == pollUsageGauge && e.value == 1 {
			return
		}
	}
	t.Fatal("poll usage gauge not set to 1")
}

func TestGaugingSubscriberMiddlewareCloseAndStop(t *testing.T) {
	meter := &recordingMeter{}
	mw := GaugingSubscriberMiddleware(meter)
	s := newStubSubscriber()

	closeHook := mw.Close(func(context.Context, messaging.WorkerContext) error { return nil })
	if err := closeHook(context.Background(), workerContext(s)); err != nil {
		t.Fatalf("close: %v", err)
	}

	stop := mw.Stop(func(context.Context, messaging.WorkerContext) error { return nil })
	if err := stop(context.Background(), workerContext(s)); err != nil {
		t.Fatalf("stop: %v", err)
	}

	var openDec, runningDec bool
	for _, e := range meter.events {
		if e.kind == "gauge" && e.dec {
			switch e.name {
			case openWorkerGauge:
				openDec = true
			case runningWorkerGauge:
				runningDec = true
			}
		}
	}
	if !openDec || !runningDec {
		t.Fatalf("openDec=%v runningDec=%v, want both", openDec, runningDec)
	}
}

func TestCountingSubscriberMiddlewareProcessingSilent(t *testing.T) {
	meter := &recordingMeter{}
	mw := CountingSubscriberMiddleware(meter)

	cfg := messaging.NewErrorHandlerRegistryConfig()
	cfg.Default(messaging.NewRetryErrorHandler(true, backoff.Fixed(time.Millisecond)))
	s := newStubSubscriber()
	s.registry = cfg.Build()

	wrapped := mw.Processing(func(context.Context, messaging.WorkerContext, messaging.Message, messaging.MessageErrorCounter) error {
		return errors.New("boom")
	})
	if err := wrapped(context.Background(), workerContext(s), testMessage(), messaging.NewMessageErrorCounter()); err == nil {
		t.Fatal("expected error")
	}

	names := meter.names("counter")
	if !contains(names, processingMessageTotalCounter) {
		t.Fatalf("counters = %v, want total", names)
	}
	if contains(names, processingMessageFailedCounter) {
		t.Fatalf("counters = %v, must not contain failed for silent handler", names)
	}
}

// --- subscriber gauges ---

func TestGaugingSubscriberMiddlewareLifecycle(t *testing.T) {
	meter := &recordingMeter{}
	mw := GaugingSubscriberMiddleware(meter)
	s := newStubSubscriber()

	open := mw.Open(func(context.Context, messaging.WorkerContext) (messaging.MessageConsumerClient, error) {
		return nil, nil
	})
	if _, err := open(context.Background(), workerContext(s)); err != nil {
		t.Fatalf("open: %v", err)
	}
	if !contains(meter.names("gauge"), openWorkerGauge) ||
		!contains(meter.names("gauge"), pollTotalGauge) ||
		!contains(meter.names("gauge"), bufferTotalGauge) ||
		!contains(meter.names("gauge"), concurrencyTotalGauge) {
		t.Fatalf("gauges = %v, want open/poll/buffer/concurrency totals", meter.names("gauge"))
	}

	start := mw.Start(func(context.Context, messaging.WorkerContext) error { return nil })
	if err := start(context.Background(), workerContext(s)); err != nil {
		t.Fatalf("start: %v", err)
	}
	if !contains(meter.names("gauge"), runningWorkerGauge) {
		t.Fatalf("gauges = %v, want running worker", meter.names("gauge"))
	}
}

func TestGaugingSubscriberMiddlewareUsage(t *testing.T) {
	meter := &recordingMeter{}
	mw := GaugingSubscriberMiddleware(meter)
	s := newStubSubscriber()

	acquire := mw.AcquireBuffer(func(context.Context, messaging.WorkerContext) error { return nil })
	if err := acquire(context.Background(), workerContext(s)); err != nil {
		t.Fatalf("acquire buffer: %v", err)
	}

	release := mw.ReleaseBuffer(func(context.Context, messaging.WorkerContext) error { return nil })
	if err := release(context.Background(), workerContext(s)); err != nil {
		t.Fatalf("release buffer: %v", err)
	}

	var inc, dec bool
	for _, e := range meter.events {
		if e.kind == "gauge" && e.name == bufferUsageGauge {
			if e.inc {
				inc = true
			}
			if e.dec {
				dec = true
			}
			if labelValue(e.labels, workerIDLabel) != "w1" {
				t.Fatalf("buffer usage gauge labels = %v, want workerId=w1", e.labels.Labels())
			}
		}
	}
	if !inc || !dec {
		t.Fatalf("buffer usage gauge: inc=%v dec=%v, want both", inc, dec)
	}
}
