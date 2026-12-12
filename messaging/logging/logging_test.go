package logging

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin/backoff"
	"github.com/gustavogitzel/golphin/messaging"
)

// --- recording logger ---

type logEntry struct {
	level string
	msg   string
	args  []any
}

type recordingLogger struct {
	entries []logEntry
}

func (l *recordingLogger) Debug(msg string, args ...any) {
	l.entries = append(l.entries, logEntry{"debug", msg, args})
}
func (l *recordingLogger) Info(msg string, args ...any) {
	l.entries = append(l.entries, logEntry{"info", msg, args})
}
func (l *recordingLogger) Warn(msg string, args ...any) {
	l.entries = append(l.entries, logEntry{"warn", msg, args})
}
func (l *recordingLogger) Error(msg string, args ...any) {
	l.entries = append(l.entries, logEntry{"error", msg, args})
}

func (l *recordingLogger) DebugContext(_ context.Context, msg string, args ...any) {
	l.Debug(msg, args...)
}
func (l *recordingLogger) InfoContext(_ context.Context, msg string, args ...any) {
	l.Info(msg, args...)
}
func (l *recordingLogger) WarnContext(_ context.Context, msg string, args ...any) {
	l.Warn(msg, args...)
}
func (l *recordingLogger) ErrorContext(_ context.Context, msg string, args ...any) {
	l.Error(msg, args...)
}

func (l *recordingLogger) count(level string) int {
	n := 0
	for _, e := range l.entries {
		if e.level == level {
			n++
		}
	}
	return n
}

func argValue(e logEntry, key string) string {
	for i := 0; i+1 < len(e.args); i += 2 {
		if k, ok := e.args[i].(string); ok && k == key {
			return e.args[i+1].(string)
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
}

func (s *stubSubscriber) ID() messaging.MessageSubscriberID { return "sub" }
func (s *stubSubscriber) Endpoint() messaging.Endpoint      { return s.endpoint }
func (s *stubSubscriber) Workers() int                      { return 1 }
func (s *stubSubscriber) StopTimeout() backoff.Backoff      { return nil }
func (s *stubSubscriber) ProcessTimeout() backoff.Backoff   { return nil }
func (s *stubSubscriber) PollTimeout() backoff.Backoff      { return backoff.Fixed(time.Millisecond) }
func (s *stubSubscriber) PollSize() int                     { return 10 }
func (s *stubSubscriber) BufferSize() int                   { return 5 }
func (s *stubSubscriber) MaxConcurrency() int               { return 4 }
func (s *stubSubscriber) CommitInterval() backoff.Backoff   { return backoff.Fixed(time.Millisecond) }
func (s *stubSubscriber) IgnoreOrdering() bool              { return false }
func (s *stubSubscriber) Handler() messaging.MessageConsumerHandler {
	return stubHandler{}
}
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

func TestLoggingEndpointValidatorMiddlewareSuccess(t *testing.T) {
	logger := &recordingLogger{}
	mw := LoggingEndpointValidatorMiddleware(logger)

	wrapped := mw(func(context.Context, messaging.Endpoint) error { return nil })
	if err := wrapped(context.Background(), "ep"); err != nil {
		t.Fatalf("validate: %v", err)
	}
	if logger.count("debug") != 2 {
		t.Fatalf("debug entries = %d, want 2", logger.count("debug"))
	}
}

func TestLoggingEndpointValidatorMiddlewareFailed(t *testing.T) {
	logger := &recordingLogger{}
	mw := LoggingEndpointValidatorMiddleware(logger)

	wrapped := mw(func(context.Context, messaging.Endpoint) error { return errors.New("boom") })
	if err := wrapped(context.Background(), "ep"); err == nil {
		t.Fatal("expected error")
	}
	if logger.count("error") != 1 {
		t.Fatalf("error entries = %d, want 1", logger.count("error"))
	}
}

// --- publisher ---

func TestLoggingPublisherMiddlewareSuccess(t *testing.T) {
	logger := &recordingLogger{}
	mw := LoggingPublisherMiddleware(logger)

	wrapped := mw(func(_ context.Context, _ messaging.MessagePublisherID, _ messaging.Endpoint, _ messaging.Message) error {
		return nil
	})
	if err := wrapped(context.Background(), "pub", "ep", testMessage()); err != nil {
		t.Fatalf("publish: %v", err)
	}
	if logger.count("debug") != 2 {
		t.Fatalf("debug entries = %d, want 2", logger.count("debug"))
	}
}

func TestLoggingPublisherMiddlewareFailed(t *testing.T) {
	logger := &recordingLogger{}
	mw := LoggingPublisherMiddleware(logger)

	wrapped := mw(func(_ context.Context, _ messaging.MessagePublisherID, _ messaging.Endpoint, _ messaging.Message) error {
		return errors.New("boom")
	})
	if err := wrapped(context.Background(), "pub", "ep", testMessage()); err == nil {
		t.Fatal("expected error")
	}
	if logger.count("error") != 1 {
		t.Fatalf("error entries = %d, want 1", logger.count("error"))
	}
}

// --- subscriber lifecycle ---

func TestLoggingSubscriberMiddlewareOpen(t *testing.T) {
	logger := &recordingLogger{}
	mw := LoggingSubscriberMiddleware(logger)
	s := newStubSubscriber()

	open := mw.Open(func(context.Context, messaging.WorkerContext) (messaging.MessageConsumerClient, error) {
		return nil, nil
	})
	if _, err := open(context.Background(), workerContext(s)); err != nil {
		t.Fatalf("open: %v", err)
	}
	if logger.count("info") != 2 {
		t.Fatalf("info entries = %d, want 2", logger.count("info"))
	}
}

// --- subscriber processing error detail ---

func TestLoggingSubscriberMiddlewareProcessingError(t *testing.T) {
	logger := &recordingLogger{}
	mw := LoggingSubscriberMiddleware(logger)
	s := newStubSubscriber()

	wrapped := mw.Processing(func(context.Context, messaging.WorkerContext, messaging.Message, messaging.MessageErrorCounter) error {
		return errors.New("boom")
	})
	if err := wrapped(context.Background(), workerContext(s), testMessage(), messaging.NewMessageErrorCounter()); err == nil {
		t.Fatal("expected error")
	}

	if logger.count("error") != 1 {
		t.Fatalf("error entries = %d, want 1", logger.count("error"))
	}
	if got := argValue(logger.entries[len(logger.entries)-1], "handler"); !strings.Contains(got, "retrying it (1)") {
		t.Fatalf("handler detail = %q, want retrying it (1)", got)
	}
}

func TestLoggingSubscriberMiddlewareProcessingSilent(t *testing.T) {
	logger := &recordingLogger{}
	mw := LoggingSubscriberMiddleware(logger)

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
	if logger.count("error") != 0 {
		t.Fatalf("error entries = %d, want 0 for silent handler", logger.count("error"))
	}
}

func TestLoggingSubscriberMiddlewareStop(t *testing.T) {
	logger := &recordingLogger{}
	mw := LoggingSubscriberMiddleware(logger)
	s := newStubSubscriber()

	stop := mw.Stop(func(context.Context, messaging.WorkerContext) error { return nil })
	if err := stop(context.Background(), workerContext(s)); err != nil {
		t.Fatalf("stop: %v", err)
	}
	if logger.count("info") != 2 {
		t.Fatalf("info entries = %d, want 2", logger.count("info"))
	}
}

func TestLoggingSubscriberMiddlewareClose(t *testing.T) {
	logger := &recordingLogger{}
	mw := LoggingSubscriberMiddleware(logger)
	s := newStubSubscriber()

	closeHook := mw.Close(func(context.Context, messaging.WorkerContext) error { return nil })
	if err := closeHook(context.Background(), workerContext(s)); err != nil {
		t.Fatalf("close: %v", err)
	}
	if logger.count("info") != 2 {
		t.Fatalf("info entries = %d, want 2", logger.count("info"))
	}
}

func TestLoggingSubscriberMiddlewareStart(t *testing.T) {
	logger := &recordingLogger{}
	mw := LoggingSubscriberMiddleware(logger)
	s := newStubSubscriber()

	start := mw.Start(func(context.Context, messaging.WorkerContext) error { return nil })
	if err := start(context.Background(), workerContext(s)); err != nil {
		t.Fatalf("start: %v", err)
	}
	if logger.count("info") != 2 {
		t.Fatalf("info entries = %d, want 2", logger.count("info"))
	}
}

func TestLoggingSubscriberMiddlewareCommitSuccess(t *testing.T) {
	logger := &recordingLogger{}
	mw := LoggingSubscriberMiddleware(logger)
	s := newStubSubscriber()

	ref := messaging.NewSimpleMessageReference("1", "k")
	commit := mw.Commit(func(context.Context, messaging.WorkerContext, []messaging.MessageReference) (messaging.MessageBatchResult, error) {
		return messaging.MessageBatchResult{Successful: []messaging.MessageReference{ref}}, nil
	})
	if _, err := commit(context.Background(), workerContext(s), nil); err != nil {
		t.Fatalf("commit: %v", err)
	}
	// "message committed" + "messages committed" debug entries
	if logger.count("debug") != 2 {
		t.Fatalf("debug entries = %d, want 2", logger.count("debug"))
	}
}

func TestLoggingSubscriberMiddlewarePoll(t *testing.T) {
	logger := &recordingLogger{}
	mw := LoggingSubscriberMiddleware(logger)
	s := newStubSubscriber()

	poll := mw.Poll(func(context.Context, messaging.WorkerContext) ([]messaging.Message, error) {
		return []messaging.Message{testMessage()}, nil
	})
	if _, err := poll(context.Background(), workerContext(s)); err != nil {
		t.Fatalf("poll: %v", err)
	}
	// one "message polled" + one "messages polled" debug entry
	if logger.count("debug") != 2 {
		t.Fatalf("debug entries = %d, want 2", logger.count("debug"))
	}
}

func TestLoggingSubscriberMiddlewareCommitFailed(t *testing.T) {
	logger := &recordingLogger{}
	mw := LoggingSubscriberMiddleware(logger)
	s := newStubSubscriber()

	ref := messaging.NewSimpleMessageReference("1", "k")
	commit := mw.Commit(func(context.Context, messaging.WorkerContext, []messaging.MessageReference) (messaging.MessageBatchResult, error) {
		return messaging.MessageBatchResult{
			Failed: []messaging.MessageError{{Ref: ref, Err: errors.New("boom")}},
		}, nil
	})
	if _, err := commit(context.Background(), workerContext(s), nil); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if logger.count("error") != 1 {
		t.Fatalf("error entries = %d, want 1", logger.count("error"))
	}
}

func TestHandlerDetailIgnoreSingleRetry(t *testing.T) {
	h := messaging.NewIgnoreErrorHandler(1, false, backoff.Fixed(time.Millisecond))
	if got := handlerDetail(h, 2); got != "ignoring it after 1 retry..." {
		t.Fatalf("handlerDetail = %q, want ignoring it after 1 retry...", got)
	}
}

// --- handlerDetail ---

func TestHandlerDetailRetry(t *testing.T) {
	h := messaging.NewRetryErrorHandler(false, backoff.Fixed(time.Millisecond))
	if got := handlerDetail(h, 2); got != "retrying it (2)..." {
		t.Fatalf("handlerDetail = %q, want retrying it (2)...", got)
	}
}

func TestHandlerDetailIgnore(t *testing.T) {
	h := messaging.NewIgnoreErrorHandler(2, false, backoff.Fixed(time.Millisecond))
	if got := handlerDetail(h, 3); got != "ignoring it after 2 retries..." {
		t.Fatalf("handlerDetail = %q, want ignoring it after 2 retries...", got)
	}
}

type stubPublisher struct{ endpoints []messaging.Endpoint }

func (p *stubPublisher) ID() messaging.MessagePublisherID         { return "pub" }
func (p *stubPublisher) Client() messaging.MessagePublisherClient { return nil }
func (p *stubPublisher) Endpoints() []messaging.Endpoint          { return p.endpoints }
func (p *stubPublisher) Publish(context.Context, messaging.Message) error {
	return nil
}

func TestHandlerDetailPublish(t *testing.T) {
	pub := &stubPublisher{endpoints: []messaging.Endpoint{"ep1", "ep2"}}
	h := messaging.NewPublishErrorHandler(0, false, backoff.Fixed(time.Millisecond), pub)
	if got := handlerDetail(h, 1); got != "publishing it to endpoint(s) ep1, ep2 without retrying..." {
		t.Fatalf("handlerDetail = %q, want publishing it to endpoint(s) ep1, ep2 without retrying...", got)
	}
}
