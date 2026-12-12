package messaging

import "context"

// MessageFunc transforms a message before publishing/handling. It is the
// execution function wrapped by MessageMiddleware.
type MessageFunc func(ctx context.Context, endpoint Endpoint, msg Message) (Message, error)

// MessageMiddleware transforms a message (e.g. adds/removes headers). It is
// shared between publishers and subscribers. The first registered middleware is
// the outermost.
type MessageMiddleware func(next MessageFunc) MessageFunc

// PublishFunc is the execution function wrapped by PublisherMiddleware.
type PublishFunc func(ctx context.Context, id MessagePublisherID, endpoint Endpoint, msg Message) error

// PublisherMiddleware wraps the publish operation. The message it receives is
// the original (undecorated) message.
type PublisherMiddleware func(next PublishFunc) PublishFunc
