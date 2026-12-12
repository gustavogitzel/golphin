package messaging

import (
	"context"
	"fmt"
	"reflect"
	"strconv"
	"time"

	"github.com/gustavogitzel/golphin/backoff"
)

const (
	errorTypeHeader       = "errorType"
	errorCountHeader      = "errorCount"
	errorStackTraceHeader = "errorStackTrace"
	errorMessageHeader    = "errorMessage"
)

// retryForever marks handlers that always retry. Any error count is greater
// than it, so the registry returns such a handler as-is.
const retryForever = -1

// MessageErrorHandler handles a message that failed processing.
type MessageErrorHandler interface {
	// Retries is the number of retries before this handler takes over. A
	// negative value means the handler always applies (retry forever).
	Retries() int
	Silent() bool
	WaitBeforeRetry() backoff.Backoff
	Handle(ctx context.Context, msg Message, err error, count int64) error
}

// RetryErrorHandler rethrows the error, causing the worker to retry.
type RetryErrorHandler struct {
	silent          bool
	waitBeforeRetry backoff.Backoff
}

// NewRetryErrorHandler builds a handler that always retries.
func NewRetryErrorHandler(silent bool, waitBeforeRetry backoff.Backoff) RetryErrorHandler {
	return RetryErrorHandler{silent: silent, waitBeforeRetry: waitBeforeRetry}
}

func (h RetryErrorHandler) Retries() int { return retryForever }
func (h RetryErrorHandler) Silent() bool { return h.silent }
func (h RetryErrorHandler) WaitBeforeRetry() backoff.Backoff {
	return h.waitBeforeRetry
}

func (h RetryErrorHandler) Handle(_ context.Context, _ Message, err error, _ int64) error {
	return err
}

// IgnoreErrorHandler swallows the error.
type IgnoreErrorHandler struct {
	retries         int
	silent          bool
	waitBeforeRetry backoff.Backoff
}

// NewIgnoreErrorHandler builds a handler that ignores the error after retries.
func NewIgnoreErrorHandler(retries int, silent bool, waitBeforeRetry backoff.Backoff) IgnoreErrorHandler {
	return IgnoreErrorHandler{retries: retries, silent: silent, waitBeforeRetry: waitBeforeRetry}
}

func (h IgnoreErrorHandler) Retries() int { return h.retries }
func (h IgnoreErrorHandler) Silent() bool { return h.silent }
func (h IgnoreErrorHandler) WaitBeforeRetry() backoff.Backoff {
	return h.waitBeforeRetry
}

func (h IgnoreErrorHandler) Handle(context.Context, Message, error, int64) error { return nil }

// PublishErrorHandler publishes the failing message (with error headers) to
// another publisher.
type PublishErrorHandler struct {
	retries         int
	silent          bool
	waitBeforeRetry backoff.Backoff
	publisher       MessagePublisher
}

// NewPublishErrorHandler builds a handler that publishes the error message.
func NewPublishErrorHandler(retries int, silent bool, waitBeforeRetry backoff.Backoff, publisher MessagePublisher) PublishErrorHandler {
	return PublishErrorHandler{retries: retries, silent: silent, waitBeforeRetry: waitBeforeRetry, publisher: publisher}
}

func (h PublishErrorHandler) Retries() int { return h.retries }
func (h PublishErrorHandler) Silent() bool { return h.silent }
func (h PublishErrorHandler) WaitBeforeRetry() backoff.Backoff {
	return h.waitBeforeRetry
}

// Publisher returns the publisher the failing message is forwarded to.
func (h PublishErrorHandler) Publisher() MessagePublisher { return h.publisher }

func (h PublishErrorHandler) Handle(ctx context.Context, msg Message, err error, count int64) error {
	available := h.publisher.Client().Policy().MaxHeadersSupported - msg.Headers.Len()
	if available < 0 {
		available = 0
	}
	var headers []MessageHeader
	if available >= 1 {
		headers = append(headers, MessageHeader{Name: errorTypeHeader, Value: reflect.TypeOf(err).String()})
	}
	if available >= 2 {
		headers = append(headers, MessageHeader{Name: errorCountHeader, Value: strconv.FormatInt(count, 10)})
	}
	if available >= 3 {
		headers = append(headers, MessageHeader{Name: errorStackTraceHeader, Value: fmt.Sprintf("%+v", err)})
	}
	if available >= 4 {
		headers = append(headers, MessageHeader{Name: errorMessageHeader, Value: err.Error()})
	}
	msg.Headers = msg.Headers.Merge(NewMessageHeaders(headers...))
	return h.publisher.Publish(ctx, msg)
}

// MessageErrorHandlerRegistry resolves a handler for an error and its count.
type MessageErrorHandlerRegistry interface {
	Find(ctx context.Context, err error, count int64) MessageErrorHandler
}

type registry struct {
	handlers map[reflect.Type]MessageErrorHandler
	def      MessageErrorHandler
}

// Find resolves the handler for err. If count has not exceeded the handler's
// retries, a retry handler is returned instead.
func (r *registry) Find(_ context.Context, err error, count int64) MessageErrorHandler {
	h := r.lookup(err)
	if count > int64(h.Retries()) {
		return h
	}
	return NewRetryErrorHandler(h.Silent(), h.WaitBeforeRetry())
}

func (r *registry) lookup(err error) MessageErrorHandler {
	if h := r.lookupTree(err); h != nil {
		return h
	}
	return r.def
}

// lookupTree walks the error chain (single and multi unwrap) looking for a
// registered type.
func (r *registry) lookupTree(err error) MessageErrorHandler {
	if err == nil {
		return nil
	}
	if h, ok := r.handlers[reflect.TypeOf(err)]; ok {
		return h
	}
	switch u := err.(type) {
	case interface{ Unwrap() error }:
		return r.lookupTree(u.Unwrap())
	case interface{ Unwrap() []error }:
		for _, e := range u.Unwrap() {
			if h := r.lookupTree(e); h != nil {
				return h
			}
		}
	}
	return nil
}

// ErrorHandlerRegistryConfig builds a MessageErrorHandlerRegistry.
type ErrorHandlerRegistryConfig struct {
	handlers map[reflect.Type]MessageErrorHandler
	def      MessageErrorHandler
}

// NewErrorHandlerRegistryConfig builds an empty registry config with a default
// retry handler (silent=false, 100ms delay).
func NewErrorHandlerRegistryConfig() *ErrorHandlerRegistryConfig {
	return &ErrorHandlerRegistryConfig{
		handlers: make(map[reflect.Type]MessageErrorHandler),
		def:      NewRetryErrorHandler(false, backoff.Fixed(100*time.Millisecond)),
	}
}

// Register registers a handler for a concrete error type.
func (c *ErrorHandlerRegistryConfig) Register(errType reflect.Type, handler MessageErrorHandler) {
	c.handlers[errType] = handler
}

// Default overrides the fallback handler used when no registered type matches.
func (c *ErrorHandlerRegistryConfig) Default(handler MessageErrorHandler) {
	c.def = handler
}

// Build returns the registry.
func (c *ErrorHandlerRegistryConfig) Build() MessageErrorHandlerRegistry {
	return &registry{handlers: c.handlers, def: c.def}
}

func typeOf[T error]() reflect.Type { return reflect.TypeOf((*T)(nil)).Elem() }

// Retry registers a retry handler for error type T.
func (c *ErrorHandlerRegistryConfig) Retry[T error](waitBeforeRetry backoff.Backoff, silent bool) {
	c.Register(typeOf[T](), NewRetryErrorHandler(silent, waitBeforeRetry))
}

// Ignore registers an ignore handler for error type T.
func (c *ErrorHandlerRegistryConfig) Ignore[T error](afterRetries int, waitBeforeRetry backoff.Backoff, silent bool) {
	c.Register(typeOf[T](), NewIgnoreErrorHandler(afterRetries, silent, waitBeforeRetry))
}

// Publish registers a publish handler for error type T.
func (c *ErrorHandlerRegistryConfig) Publish[T error](afterRetries int, waitBeforeRetry backoff.Backoff, silent bool, publisher MessagePublisher) {
	c.Register(typeOf[T](), NewPublishErrorHandler(afterRetries, silent, waitBeforeRetry, publisher))
}
