// Package logging provides messaging middleware that logs endpoint
// validation, publish and consume lifecycle events through the framework's
// logging.Logger facade.
package logging

import (
	"context"
	"time"

	"github.com/gustavogitzel/golphin/logging"
	"github.com/gustavogitzel/golphin/messaging"
)

// LoggingEndpointValidatorMiddleware logs endpoint validations and their
// durations.
func LoggingEndpointValidatorMiddleware(l logging.Logger) messaging.EndpointValidatorMiddleware {
	return func(next messaging.ValidateFunc) messaging.ValidateFunc {
		return func(ctx context.Context, endpoint messaging.Endpoint) error {
			l.DebugContext(ctx, "validating endpoint", "endpoint", endpoint.String())

			start := time.Now()
			err := next(ctx, endpoint)
			if err != nil {
				l.ErrorContext(ctx, "failed to validate endpoint", "endpoint", endpoint.String(), "error", err)
				return err
			}

			l.DebugContext(ctx, "endpoint validated", "endpoint", endpoint.String(), "duration", time.Since(start))
			return nil
		}
	}
}

// LoggingPublisherMiddleware logs publishes and their durations.
func LoggingPublisherMiddleware(l logging.Logger) messaging.PublisherMiddleware {
	return func(next messaging.PublishFunc) messaging.PublishFunc {
		return func(ctx context.Context, id messaging.MessagePublisherID, endpoint messaging.Endpoint, msg messaging.Message) error {
			l.DebugContext(ctx, "publishing message",
				"publisherId", id.String(),
				"messageId", msg.Ref.ID().String(),
				"messageKey", msg.Ref.Key().String(),
				"endpoint", endpoint.String(),
			)

			start := time.Now()
			err := next(ctx, id, endpoint, msg)
			if err != nil {
				l.ErrorContext(ctx, "failed to publish message",
					"publisherId", id.String(),
					"messageId", msg.Ref.ID().String(),
					"messageKey", msg.Ref.Key().String(),
					"endpoint", endpoint.String(),
					"error", err,
				)
				return err
			}

			l.DebugContext(ctx, "message published",
				"publisherId", id.String(),
				"messageId", msg.Ref.ID().String(),
				"messageKey", msg.Ref.Key().String(),
				"endpoint", endpoint.String(),
				"duration", time.Since(start),
			)
			return nil
		}
	}
}

// LoggingSubscriberMiddleware logs the worker lifecycle (open/close/start/stop),
// polls, commits and processing, including which error handler will take over
// when a message fails.
func LoggingSubscriberMiddleware(l logging.Logger) messaging.SubscriberMiddleware {
	return messaging.SubscriberMiddleware{
		Open: func(next messaging.OpenFunc) messaging.OpenFunc {
			return func(ctx context.Context, wc messaging.WorkerContext) (messaging.MessageConsumerClient, error) {
				endpoint := wc.Subscriber.Endpoint().String()

				l.InfoContext(ctx, "opening worker", "workerId", wc.WorkerID.String(), "endpoint", endpoint)
				start := time.Now()
				client, err := next(ctx, wc)
				if err != nil {
					l.ErrorContext(ctx, "failed to open worker", "workerId", wc.WorkerID.String(), "endpoint", endpoint, "error", err)
					return client, err
				}
				l.InfoContext(ctx, "worker opened", "workerId", wc.WorkerID.String(), "endpoint", endpoint, "duration", time.Since(start))
				return client, nil
			}
		},
		Close: func(next messaging.CloseFunc) messaging.CloseFunc {
			return func(ctx context.Context, wc messaging.WorkerContext) error {
				endpoint := wc.Subscriber.Endpoint().String()

				l.InfoContext(ctx, "closing worker", "workerId", wc.WorkerID.String(), "endpoint", endpoint)
				start := time.Now()
				err := next(ctx, wc)
				if err != nil {
					l.ErrorContext(ctx, "failed to close worker", "workerId", wc.WorkerID.String(), "endpoint", endpoint, "error", err)
					return err
				}
				l.InfoContext(ctx, "worker closed", "workerId", wc.WorkerID.String(), "endpoint", endpoint, "duration", time.Since(start))
				return nil
			}
		},
		Start: func(next messaging.StartFunc) messaging.StartFunc {
			return func(ctx context.Context, wc messaging.WorkerContext) error {
				endpoint := wc.Subscriber.Endpoint().String()

				l.InfoContext(ctx, "starting worker", "workerId", wc.WorkerID.String(), "endpoint", endpoint)
				start := time.Now()
				err := next(ctx, wc)
				if err != nil {
					l.ErrorContext(ctx, "failed to start worker", "workerId", wc.WorkerID.String(), "endpoint", endpoint, "error", err)
					return err
				}
				l.InfoContext(ctx, "worker started", "workerId", wc.WorkerID.String(), "endpoint", endpoint, "duration", time.Since(start))
				return nil
			}
		},
		Stop: func(next messaging.StopFunc) messaging.StopFunc {
			return func(ctx context.Context, wc messaging.WorkerContext) error {
				endpoint := wc.Subscriber.Endpoint().String()

				l.InfoContext(ctx, "stopping worker", "workerId", wc.WorkerID.String(), "endpoint", endpoint)
				start := time.Now()
				err := next(ctx, wc)
				if err != nil {
					l.ErrorContext(ctx, "failed to stop worker", "workerId", wc.WorkerID.String(), "endpoint", endpoint, "error", err)
					return err
				}
				l.InfoContext(ctx, "worker stopped", "workerId", wc.WorkerID.String(), "endpoint", endpoint, "duration", time.Since(start))
				return nil
			}
		},
		Poll: func(next messaging.PollFunc) messaging.PollFunc {
			return func(ctx context.Context, wc messaging.WorkerContext) ([]messaging.Message, error) {
				endpoint := wc.Subscriber.Endpoint().String()

				start := time.Now()
				messages, err := next(ctx, wc)
				if err != nil {
					l.ErrorContext(ctx, "failed to poll messages", "workerId", wc.WorkerID.String(), "endpoint", endpoint, "error", err)
					return messages, err
				}

				for _, msg := range messages {
					l.DebugContext(ctx, "message polled",
						"workerId", wc.WorkerID.String(),
						"messageId", msg.Ref.ID().String(),
						"messageKey", msg.Ref.Key().String(),
						"endpoint", endpoint,
					)
				}
				if len(messages) > 0 {
					l.DebugContext(ctx, "messages polled",
						"workerId", wc.WorkerID.String(),
						"endpoint", endpoint,
						"count", len(messages),
						"duration", time.Since(start),
					)
				}
				return messages, nil
			}
		},
		Commit: func(next messaging.CommitFunc) messaging.CommitFunc {
			return func(ctx context.Context, wc messaging.WorkerContext, refs []messaging.MessageReference) (messaging.MessageBatchResult, error) {
				endpoint := wc.Subscriber.Endpoint().String()

				start := time.Now()
				result, err := next(ctx, wc, refs)
				if err != nil {
					l.ErrorContext(ctx, "failed to commit messages", "workerId", wc.WorkerID.String(), "endpoint", endpoint, "error", err)
					return result, err
				}

				for _, ref := range result.Successful {
					l.DebugContext(ctx, "message committed",
						"workerId", wc.WorkerID.String(),
						"messageId", ref.ID().String(),
						"messageKey", ref.Key().String(),
						"endpoint", endpoint,
					)
				}
				if len(result.Successful) > 0 {
					l.DebugContext(ctx, "messages committed",
						"workerId", wc.WorkerID.String(),
						"endpoint", endpoint,
						"count", len(result.Successful),
						"duration", time.Since(start),
					)
				}
				for _, messageError := range result.Failed {
					l.ErrorContext(ctx, "failed to commit message",
						"workerId", wc.WorkerID.String(),
						"messageId", messageError.Ref.ID().String(),
						"messageKey", messageError.Ref.Key().String(),
						"endpoint", endpoint,
						"error", messageError.Err,
					)
				}
				return result, nil
			}
		},
		Processing: func(next messaging.ProcessingFunc) messaging.ProcessingFunc {
			return func(ctx context.Context, wc messaging.WorkerContext, msg messaging.Message, counter messaging.MessageErrorCounter) error {
				endpoint := wc.Subscriber.Endpoint().String()

				l.DebugContext(ctx, "processing message",
					"workerId", wc.WorkerID.String(),
					"messageId", msg.Ref.ID().String(),
					"messageKey", msg.Ref.Key().String(),
					"endpoint", endpoint,
				)

				start := time.Now()
				err := next(ctx, wc, msg, counter)
				if err == nil {
					l.DebugContext(ctx, "message processed",
						"workerId", wc.WorkerID.String(),
						"messageId", msg.Ref.ID().String(),
						"messageKey", msg.Ref.Key().String(),
						"endpoint", endpoint,
						"duration", time.Since(start),
					)
					return nil
				}

				errorCount := counter.IncAndGet(err)
				handler := wc.Subscriber.ErrorHandlerRegistry().Find(ctx, err, errorCount)
				if !handler.Silent() {
					l.ErrorContext(ctx, "failed to process message",
						"workerId", wc.WorkerID.String(),
						"messageId", msg.Ref.ID().String(),
						"messageKey", msg.Ref.Key().String(),
						"endpoint", endpoint,
						"handler", handlerDetail(handler, errorCount),
						"error", err,
					)
				}
				return err
			}
		},
	}
}
