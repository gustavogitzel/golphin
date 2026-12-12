package messaging

import (
	"context"
	"fmt"
)

// DefaultHeadersMessageMiddleware merges defaultHeaders under the message's own
// headers (the message headers win on conflict).
func DefaultHeadersMessageMiddleware(defaultHeaders MessageHeaders) (MessageMiddleware, error) {
	if defaultHeaders.Len() == 0 {
		return nil, fmt.Errorf("default headers cannot be empty")
	}
	return func(next MessageFunc) MessageFunc {
		return func(ctx context.Context, endpoint Endpoint, msg Message) (Message, error) {
			msg.Headers = defaultHeaders.Merge(msg.Headers)
			return next(ctx, endpoint, msg)
		}
	}, nil
}

// ExcludedHeadersMessageMiddleware removes the excluded header names from the
// message.
func ExcludedHeadersMessageMiddleware(excludedHeaders []string) (MessageMiddleware, error) {
	if len(excludedHeaders) == 0 {
		return nil, fmt.Errorf("excluded headers cannot be empty")
	}
	return func(next MessageFunc) MessageFunc {
		return func(ctx context.Context, endpoint Endpoint, msg Message) (Message, error) {
			msg.Headers = msg.Headers.WithoutAll(excludedHeaders...)
			return next(ctx, endpoint, msg)
		}
	}, nil
}
