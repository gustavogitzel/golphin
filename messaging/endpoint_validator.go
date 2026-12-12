package messaging

import (
	"context"
	"sync"
	"time"
)

// EndpointValidatorClient is the broker-specific endpoint validation port.
type EndpointValidatorClient interface {
	Validate(ctx context.Context, endpoint Endpoint) error
	Close() error
}

// ValidateFunc is the execution function wrapped by EndpointValidatorMiddleware.
type ValidateFunc func(ctx context.Context, endpoint Endpoint) error

// EndpointValidatorMiddleware wraps endpoint validation.
type EndpointValidatorMiddleware func(next ValidateFunc) ValidateFunc

// EndpointValidator validates an endpoint before use.
type EndpointValidator struct {
	client EndpointValidatorClient
	mws    []EndpointValidatorMiddleware
}

// NewEndpointValidator builds an EndpointValidator from a client and
// middlewares.
func NewEndpointValidator(client EndpointValidatorClient, opts ...EndpointValidatorMiddleware) *EndpointValidator {
	return &EndpointValidator{client: client, mws: opts}
}

// Validate validates the endpoint, applying the middlewares.
func (v *EndpointValidator) Validate(ctx context.Context, endpoint Endpoint) error {
	execution := ValidateFunc(func(ctx context.Context, endpoint Endpoint) error {
		return v.client.Validate(ctx, endpoint)
	})
	for i := len(v.mws) - 1; i >= 0; i-- {
		execution = v.mws[i](execution)
	}
	return execution(ctx, endpoint)
}

// Close closes the validator client.
func (v *EndpointValidator) Close() error {
	return v.client.Close()
}

// CachedEndpointValidatorMiddleware caches successful validations for ttl.
// Note: here a fixed TTL is used for
// determinism.
func CachedEndpointValidatorMiddleware(ttl time.Duration) EndpointValidatorMiddleware {
	var (
		mu    sync.Mutex
		cache = make(map[Endpoint]time.Time)
	)
	return func(next ValidateFunc) ValidateFunc {
		return func(ctx context.Context, endpoint Endpoint) error {
			mu.Lock()
			expiry, ok := cache[endpoint]
			mu.Unlock()
			if ok && time.Now().Before(expiry) {
				return nil
			}

			if err := next(ctx, endpoint); err != nil {
				return err
			}

			mu.Lock()
			cache[endpoint] = time.Now().Add(ttl)
			mu.Unlock()
			return nil
		}
	}
}
