package messaging

import "context"

// WorkerContext carries the subscriber and worker identity for subscriber
// middleware hooks.
type WorkerContext struct {
	Subscriber MessageSubscriber
	WorkerID   WorkerID
}

// SubscriberMiddleware hooks into the lifecycle of a consumer worker. Every
// field is optional (nil means no-op).
type SubscriberMiddleware struct {
	// Open wraps the creation of the consumer client.
	Open func(next OpenFunc) OpenFunc
	// Close wraps the closing of the consumer client.
	Close func(next CloseFunc) CloseFunc
	// Start wraps the client subscription.
	Start func(next StartFunc) StartFunc
	// Stop wraps the worker stop (abort + unsubscribe).
	Stop func(next StopFunc) StopFunc
	// Poll wraps a client poll.
	Poll func(next PollFunc) PollFunc
	// Commit wraps a client commit.
	Commit func(next CommitFunc) CommitFunc
	// Processing wraps the message handler invocation.
	Processing func(next ProcessingFunc) ProcessingFunc
	// AcquireBuffer wraps acquiring a buffer slot.
	AcquireBuffer func(next AcquireFunc) AcquireFunc
	// ReleaseBuffer wraps releasing a buffer slot.
	ReleaseBuffer func(next AcquireFunc) AcquireFunc
	// AcquireConcurrency wraps acquiring a processing slot.
	AcquireConcurrency func(next AcquireFunc) AcquireFunc
	// ReleaseConcurrency wraps releasing a processing slot.
	ReleaseConcurrency func(next AcquireFunc) AcquireFunc
}

// OpenFunc creates a consumer client for a worker.
type OpenFunc func(ctx context.Context, wc WorkerContext) (MessageConsumerClient, error)

// CloseFunc closes a consumer client.
type CloseFunc func(ctx context.Context, wc WorkerContext) error

// StartFunc subscribes a consumer client.
type StartFunc func(ctx context.Context, wc WorkerContext) error

// StopFunc stops a worker (abort + unsubscribe).
type StopFunc func(ctx context.Context, wc WorkerContext) error

// PollFunc polls the consumer client.
type PollFunc func(ctx context.Context, wc WorkerContext) ([]Message, error)

// CommitFunc commits message references.
type CommitFunc func(ctx context.Context, wc WorkerContext, refs []MessageReference) (MessageBatchResult, error)

// ProcessingFunc handles a message.
type ProcessingFunc func(ctx context.Context, wc WorkerContext, msg Message, counter MessageErrorCounter) error

// AcquireFunc acquires/releases a semaphore slot.
type AcquireFunc func(ctx context.Context, wc WorkerContext) error
