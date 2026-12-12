package metrics

import (
	"context"
	"time"

	"github.com/gustavogitzel/golphin/messaging"
	"github.com/gustavogitzel/golphin/metrics"
)

// --- counters ---

const (
	pollMessageSuccessfulCounter       = "golphin.messaging.consumer.poll.message.successful.counter"
	pollBatchTotalCounter              = "golphin.messaging.consumer.poll.batch.total.counter"
	pollBatchEmptyCounter              = "golphin.messaging.consumer.poll.batch.empty.counter"
	pollBatchSuccessfulCounter         = "golphin.messaging.consumer.poll.batch.successful.counter"
	pollBatchFailedCounter             = "golphin.messaging.consumer.poll.batch.failed.counter"
	processingMessageTotalCounter      = "golphin.messaging.consumer.processing.message.total.counter"
	processingMessageSuccessfulCounter = "golphin.messaging.consumer.processing.message.successful.counter"
	processingMessageFailedCounter     = "golphin.messaging.consumer.processing.message.failed.counter"
	commitMessageTotalCounter          = "golphin.messaging.consumer.commit.message.total.counter"
	commitMessageSuccessfulCounter     = "golphin.messaging.consumer.commit.message.successful.counter"
	commitMessageFailedCounter         = "golphin.messaging.consumer.commit.message.failed.counter"
)

// --- timers ---

const (
	pollMessageDelayTimer       = "golphin.messaging.consumer.poll.message.delay.timer"
	pollBatchTotalTimer         = "golphin.messaging.consumer.poll.batch.total.timer"
	processingMessageDelayTimer = "golphin.messaging.consumer.processing.message.delay.timer"
	processingMessageTotalTimer = "golphin.messaging.consumer.processing.message.total.timer"
	commitMessageTotalTimer     = "golphin.messaging.consumer.commit.message.total.timer"
)

// --- gauges ---

const (
	openWorkerGauge       = "golphin.messaging.consumer.worker.open.gauge"
	runningWorkerGauge    = "golphin.messaging.consumer.worker.running.gauge"
	pollTotalGauge        = "golphin.messaging.consumer.poll.total.gauge"
	pollUsageGauge        = "golphin.messaging.consumer.poll.usage.gauge"
	bufferTotalGauge      = "golphin.messaging.consumer.buffer.total.gauge"
	bufferUsageGauge      = "golphin.messaging.consumer.buffer.usage.gauge"
	concurrencyTotalGauge = "golphin.messaging.consumer.concurrency.total.gauge"
	concurrencyUsageGauge = "golphin.messaging.consumer.concurrency.usage.gauge"
)

// CountingSubscriberMiddleware counts polled, processed and committed messages.
func CountingSubscriberMiddleware(meter metrics.Meter) messaging.SubscriberMiddleware {
	return messaging.SubscriberMiddleware{
		Poll: func(next messaging.PollFunc) messaging.PollFunc {
			return func(ctx context.Context, wc messaging.WorkerContext) ([]messaging.Message, error) {
				labels := consumerWorkerLabels(wc.Subscriber, wc.WorkerID)

				messages, err := next(ctx, wc)
				if err != nil {
					meter.Counter(pollBatchFailedCounter, "Failed message consumer poll batch counter", consumerWorkerErrorLabels(wc.Subscriber, wc.WorkerID, err)).Inc()
					meter.Counter(pollBatchTotalCounter, "Total message consumer poll batch counter", labels).Inc()
					return messages, err
				}

				if len(messages) == 0 {
					meter.Counter(pollBatchEmptyCounter, "Empty message consumer poll batch counter", labels).Inc()
				} else {
					meter.Counter(pollBatchSuccessfulCounter, "Successful message consumer poll batch counter", labels).Inc()
					meter.Counter(pollMessageSuccessfulCounter, "Successful message consumer poll message counter", labels).Add(float64(len(messages)))
				}
				meter.Counter(pollBatchTotalCounter, "Total message consumer poll batch counter", labels).Inc()
				return messages, nil
			}
		},
		Commit: func(next messaging.CommitFunc) messaging.CommitFunc {
			return func(ctx context.Context, wc messaging.WorkerContext, refs []messaging.MessageReference) (messaging.MessageBatchResult, error) {
				labels := consumerWorkerLabels(wc.Subscriber, wc.WorkerID)
				total := len(refs)

				result, err := next(ctx, wc, refs)
				if err != nil {
					meter.Counter(commitMessageFailedCounter, "Failed message consumer commit message counter", consumerWorkerErrorLabels(wc.Subscriber, wc.WorkerID, err)).Add(float64(total))
					meter.Counter(commitMessageTotalCounter, "Total message consumer commit message counter", labels).Add(float64(total))
					return result, err
				}

				meter.Counter(commitMessageSuccessfulCounter, "Successful message consumer commit message counter", labels).Add(float64(len(result.Successful)))
				for _, messageError := range result.Failed {
					meter.Counter(commitMessageFailedCounter, "Failed message consumer commit message counter", consumerWorkerErrorLabels(wc.Subscriber, wc.WorkerID, messageError.Err)).Inc()
				}
				meter.Counter(commitMessageTotalCounter, "Total message consumer commit message counter", labels).Add(float64(total))
				return result, nil
			}
		},
		Processing: func(next messaging.ProcessingFunc) messaging.ProcessingFunc {
			return func(ctx context.Context, wc messaging.WorkerContext, msg messaging.Message, counter messaging.MessageErrorCounter) error {
				labels := consumerWorkerLabels(wc.Subscriber, wc.WorkerID)

				err := next(ctx, wc, msg, counter)

				meter.Counter(processingMessageTotalCounter, "Total message consumer processing message counter", labels).Inc()
				if err != nil {
					errorCount := counter.IncAndGet(err)
					handler := wc.Subscriber.ErrorHandlerRegistry().Find(ctx, err, errorCount)
					if !handler.Silent() {
						meter.Counter(processingMessageFailedCounter, "Failed message consumer processing message counter", consumerWorkerErrorLabels(wc.Subscriber, wc.WorkerID, err)).Inc()
					}
				} else {
					meter.Counter(processingMessageSuccessfulCounter, "Successful message consumer processing message counter", labels).Inc()
				}
				return err
			}
		},
	}
}

// TimingSubscriberMiddleware records poll, processing and commit durations, as
// well as message delays (since the message was created).
func TimingSubscriberMiddleware(meter metrics.Meter) messaging.SubscriberMiddleware {
	return messaging.SubscriberMiddleware{
		Poll: func(next messaging.PollFunc) messaging.PollFunc {
			return func(ctx context.Context, wc messaging.WorkerContext) ([]messaging.Message, error) {
				labels := consumerWorkerLabels(wc.Subscriber, wc.WorkerID)

				start := time.Now()
				defer func() {
					meter.Timer(pollBatchTotalTimer, "Total message consumer poll batch timer", labels).Record(time.Since(start))
				}()

				messages, err := next(ctx, wc)
				now := time.Now()
				for _, msg := range messages {
					meter.Timer(pollMessageDelayTimer, "Delayed message consumer poll message timer", labels).Record(now.Sub(msg.Timestamp))
				}
				return messages, err
			}
		},
		Commit: func(next messaging.CommitFunc) messaging.CommitFunc {
			return func(ctx context.Context, wc messaging.WorkerContext, refs []messaging.MessageReference) (messaging.MessageBatchResult, error) {
				labels := consumerWorkerLabels(wc.Subscriber, wc.WorkerID)

				start := time.Now()
				defer func() {
					meter.Timer(commitMessageTotalTimer, "Total message consumer commit message timer", labels).Record(time.Since(start))
				}()
				return next(ctx, wc, refs)
			}
		},
		Processing: func(next messaging.ProcessingFunc) messaging.ProcessingFunc {
			return func(ctx context.Context, wc messaging.WorkerContext, msg messaging.Message, counter messaging.MessageErrorCounter) error {
				labels := consumerWorkerLabels(wc.Subscriber, wc.WorkerID)

				if counter.IsEmpty() {
					meter.Timer(processingMessageDelayTimer, "Delayed message consumer processing message timer", labels).Record(time.Since(msg.Timestamp))
				}

				start := time.Now()
				defer func() {
					meter.Timer(processingMessageTotalTimer, "Total message consumer processing message timer", labels).Record(time.Since(start))
				}()
				return next(ctx, wc, msg, counter)
			}
		},
	}
}

// GaugingSubscriberMiddleware reports worker open/running counts and poll,
// buffer and concurrency usage per worker.
func GaugingSubscriberMiddleware(meter metrics.Meter) messaging.SubscriberMiddleware {
	return messaging.SubscriberMiddleware{
		Open: func(next messaging.OpenFunc) messaging.OpenFunc {
			return func(ctx context.Context, wc messaging.WorkerContext) (messaging.MessageConsumerClient, error) {
				client, err := next(ctx, wc)
				if err != nil {
					return client, err
				}
				labels := consumerLabels(wc.Subscriber)
				meter.Gauge(openWorkerGauge, "Open message consumer worker gauge", labels).Inc()
				meter.Gauge(pollTotalGauge, "Message consumer poll total gauge", labels).Set(float64(wc.Subscriber.PollSize()))
				meter.Gauge(bufferTotalGauge, "Message consumer buffer total gauge", labels).Set(float64(wc.Subscriber.BufferSize()))
				meter.Gauge(concurrencyTotalGauge, "Message consumer concurrency total gauge", labels).Set(float64(wc.Subscriber.MaxConcurrency()))
				return client, nil
			}
		},
		Close: func(next messaging.CloseFunc) messaging.CloseFunc {
			return func(ctx context.Context, wc messaging.WorkerContext) error {
				if err := next(ctx, wc); err != nil {
					return err
				}
				meter.Gauge(openWorkerGauge, "Open message consumer worker gauge", consumerLabels(wc.Subscriber)).Dec()
				meter.Gauge(pollUsageGauge, "Message consumer poll usage gauge", consumerWorkerLabels(wc.Subscriber, wc.WorkerID)).Set(0)
				return nil
			}
		},
		Start: func(next messaging.StartFunc) messaging.StartFunc {
			return func(ctx context.Context, wc messaging.WorkerContext) error {
				if err := next(ctx, wc); err != nil {
					return err
				}
				meter.Gauge(runningWorkerGauge, "Running message consumer worker gauge", consumerLabels(wc.Subscriber)).Inc()
				return nil
			}
		},
		Stop: func(next messaging.StopFunc) messaging.StopFunc {
			return func(ctx context.Context, wc messaging.WorkerContext) error {
				if err := next(ctx, wc); err != nil {
					return err
				}
				meter.Gauge(runningWorkerGauge, "Running message consumer worker gauge", consumerLabels(wc.Subscriber)).Dec()
				return nil
			}
		},
		Poll: func(next messaging.PollFunc) messaging.PollFunc {
			return func(ctx context.Context, wc messaging.WorkerContext) ([]messaging.Message, error) {
				messages, err := next(ctx, wc)
				if err != nil {
					return messages, err
				}
				meter.Gauge(pollUsageGauge, "Message consumer poll usage gauge", consumerWorkerLabels(wc.Subscriber, wc.WorkerID)).Set(float64(len(messages)))
				return messages, nil
			}
		},
		AcquireBuffer: func(next messaging.AcquireFunc) messaging.AcquireFunc {
			return func(ctx context.Context, wc messaging.WorkerContext) error {
				if err := next(ctx, wc); err != nil {
					return err
				}
				meter.Gauge(bufferUsageGauge, "Message consumer buffer usage gauge", consumerWorkerLabels(wc.Subscriber, wc.WorkerID)).Inc()
				return nil
			}
		},
		ReleaseBuffer: func(next messaging.AcquireFunc) messaging.AcquireFunc {
			return func(ctx context.Context, wc messaging.WorkerContext) error {
				if err := next(ctx, wc); err != nil {
					return err
				}
				meter.Gauge(bufferUsageGauge, "Message consumer buffer usage gauge", consumerWorkerLabels(wc.Subscriber, wc.WorkerID)).Dec()
				return nil
			}
		},
		AcquireConcurrency: func(next messaging.AcquireFunc) messaging.AcquireFunc {
			return func(ctx context.Context, wc messaging.WorkerContext) error {
				if err := next(ctx, wc); err != nil {
					return err
				}
				meter.Gauge(concurrencyUsageGauge, "Message consumer concurrency usage gauge", consumerWorkerLabels(wc.Subscriber, wc.WorkerID)).Inc()
				return nil
			}
		},
		ReleaseConcurrency: func(next messaging.AcquireFunc) messaging.AcquireFunc {
			return func(ctx context.Context, wc messaging.WorkerContext) error {
				if err := next(ctx, wc); err != nil {
					return err
				}
				meter.Gauge(concurrencyUsageGauge, "Message consumer concurrency usage gauge", consumerWorkerLabels(wc.Subscriber, wc.WorkerID)).Dec()
				return nil
			}
		},
	}
}
