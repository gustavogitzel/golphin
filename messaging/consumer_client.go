package messaging

import (
	"context"
	"fmt"
	"time"
)

// MessageConsumerClient is the broker-specific consume port.
type MessageConsumerClient interface {
	Subscribe(ctx context.Context) error
	Unsubscribe(ctx context.Context) error
	Abort(ctx context.Context) error
	Poll(ctx context.Context) ([]Message, error)
	HasExpired(ctx context.Context, ref MessageReference) (bool, error)
	Commit(ctx context.Context, refs []MessageReference) (MessageBatchResult, error)
	Close(ctx context.Context) error
}

// MessageConsumerClientFactory creates a consumer client for a worker.
type MessageConsumerClientFactory interface {
	Policy() MessageConsumerClientPolicy
	Create(ctx context.Context, subscriber MessageSubscriber, workerID WorkerID) (MessageConsumerClient, error)
}

// MessageConsumerClientPolicy declares the capabilities and limits of a
// consumer client.
type MessageConsumerClientPolicy struct {
	MaxPollSize         int
	MinPollTimeout      time.Duration
	MaxCommitSize       int
	MinCommitInterval   time.Duration
	AllowParallelCommit bool
}

// Validate checks the subscriber configuration against the policy limits.
func (p MessageConsumerClientPolicy) Validate(s MessageSubscriber) error {
	if s.PollSize() > p.MaxPollSize {
		return fmt.Errorf(
			"parameter 'pollSize' configured for endpoint %s must be less than or equal to %d, actual: %d",
			s.Endpoint(), p.MaxPollSize, s.PollSize(),
		)
	}
	if s.PollTimeout().InitialDelay() < p.MinPollTimeout {
		return fmt.Errorf(
			"parameter 'pollTimeout' configured for endpoint %s must be greater than or equal to %v, actual: %v",
			s.Endpoint(), p.MinPollTimeout, s.PollTimeout().InitialDelay(),
		)
	}
	if s.CommitInterval().InitialDelay() < p.MinCommitInterval {
		return fmt.Errorf(
			"parameter 'commitInterval' configured for endpoint %s must be greater than or equal to %v, actual: %v",
			s.Endpoint(), p.MinCommitInterval, s.CommitInterval().InitialDelay(),
		)
	}
	return nil
}
