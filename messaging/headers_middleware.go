package messaging

import "context"

// WithExcludedHeaders returns a message middleware that removes the named
// headers from every message passing through.
func WithExcludedHeaders(names ...string) MessageMiddleware {
	return func(next MessageFunc) MessageFunc {
		return func(ctx context.Context, endpoint Endpoint, msg Message) (Message, error) {
			msg.Headers = msg.Headers.WithoutAll(names...)
			return next(ctx, endpoint, msg)
		}
	}
}

// WithDefaultHeaders returns a message middleware that adds the given headers to
// every message passing through. Following "default" semantics, a default header
// is added only when the message does not already carry a header with the same
// name: existing headers are never overwritten.
func WithDefaultHeaders(headers ...MessageHeader) MessageMiddleware {
	return func(next MessageFunc) MessageFunc {
		return func(ctx context.Context, endpoint Endpoint, msg Message) (Message, error) {
			for _, h := range headers {
				if _, ok := msg.Headers.Get(h.Name); !ok {
					msg.Headers = msg.Headers.With(h)
				}
			}
			return next(ctx, endpoint, msg)
		}
	}
}
