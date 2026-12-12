package autoconfigure

import (
	"fmt"
	"time"

	"github.com/gustavogitzel/golphin/backoff"
	"github.com/gustavogitzel/golphin/config"
	"github.com/gustavogitzel/golphin/messaging"
)

// defaultErrorHandlerBackoff is the fallback backoff when the YAML handler does
// not declare a wait-before-retry block. It mirrors the framework's previous
// hardcoded default (retry forever, 100ms fixed).
const defaultErrorHandlerBackoff = 100 * time.Millisecond

// publisherBuilder builds a message publisher for a publish error handler (the
// DLQ). It is injected by the wiring's Subscriber, which owns the broker clients;
// the error-handler conversion itself stays backend-agnostic.
type publisherBuilder func(config.PublisherConfig) (messaging.MessagePublisher, error)

// errorHandlerRegistryConfig builds an ErrorHandlerRegistryConfig from the
// subscriber's `error-handlers` list. Only the default handler (no `on-errors`,
// or `on-errors: ["*"]`) is wired here; per-type handlers are registered at the
// application bootstrap via the generic ErrorHandlerRegistryConfig API (Retry /
// Ignore / Publish), because the framework cannot know the application's domain
// error types.
func errorHandlerRegistryConfig(handlers []config.ErrorHandlerConfig, publisher publisherBuilder) (*messaging.ErrorHandlerRegistryConfig, error) {
	registry := messaging.NewErrorHandlerRegistryConfig()
	for _, h := range handlers {
		if !isDefaultHandler(h) {
			return nil, fmt.Errorf(
				"on-errors %v selects specific error types, which is not supported in YAML; register it per-type via the bootstrap WithErrorHandlers hook",
				h.OnErrors,
			)
		}
		dh, err := defaultErrorHandler(h, publisher)
		if err != nil {
			return nil, err
		}
		registry.Default(dh)
	}
	return registry, nil
}

// isDefaultHandler reports whether the handler is the default (catch-all) one:
// no on-errors, or an explicit "*".
func isDefaultHandler(h config.ErrorHandlerConfig) bool {
	if len(h.OnErrors) == 0 {
		return true
	}
	for _, e := range h.OnErrors {
		if e == "*" {
			return true
		}
	}
	return false
}

// defaultErrorHandler builds the catch-all MessageErrorHandler from an
// ErrorHandlerConfig (action + retries + silent + backoff). For the "publish"
// action it builds the DLQ publisher via the injected publisher builder.
func defaultErrorHandler(h config.ErrorHandlerConfig, publisher publisherBuilder) (messaging.MessageErrorHandler, error) {
	wait := backoff.Fixed(defaultErrorHandlerBackoff)
	if h.WaitBeforeRetry != nil {
		var err error
		wait, err = backoffFromConfig(*h.WaitBeforeRetry)
		if err != nil {
			return nil, fmt.Errorf("wait-before-retry: %w", err)
		}
	}
	switch h.Action {
	case "", "retry":
		return messaging.NewRetryErrorHandler(h.Silent, wait), nil
	case "ignore":
		return messaging.NewIgnoreErrorHandler(h.Retries, h.Silent, wait), nil
	case "publish":
		if publisher == nil {
			return nil, fmt.Errorf("action %q requires a publish target", h.Action)
		}
		if h.Publish == nil {
			return nil, fmt.Errorf("action %q requires a publish block", h.Action)
		}
		p, err := publisher(*h.Publish)
		if err != nil {
			return nil, fmt.Errorf("publish: %w", err)
		}
		return messaging.NewPublishErrorHandler(h.Retries, h.Silent, wait, p), nil
	default:
		return nil, fmt.Errorf("unsupported error handler action %q", h.Action)
	}
}

// backoffFromConfig builds a backoff.Backoff from a BackoffDelayConfig
// (initial-delay, optional max-delay, strategy).
func backoffFromConfig(cfg config.BackoffDelayConfig) (backoff.Backoff, error) {
	initial, err := time.ParseDuration(cfg.InitialDelay)
	if err != nil {
		return nil, fmt.Errorf("initial-delay: %w", err)
	}
	max := initial
	if cfg.MaxDelay != "" {
		max, err = time.ParseDuration(cfg.MaxDelay)
		if err != nil {
			return nil, fmt.Errorf("max-delay: %w", err)
		}
	}
	switch cfg.Strategy {
	case "", "fixed":
		return backoff.Fixed(initial), nil
	case "fibonacci":
		return backoff.Fibonacci(initial, max), nil
	case "linear":
		return backoff.Linear(initial, max), nil
	default:
		return nil, fmt.Errorf("unsupported backoff strategy %q", cfg.Strategy)
	}
}
