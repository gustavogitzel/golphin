package messaging

// Endpoint identifies a message endpoint (topic, queue, stream, ...).
type Endpoint string

func (e Endpoint) String() string { return string(e) }

// MessageID uniquely identifies a message within its endpoint.
type MessageID string

func (m MessageID) String() string { return string(m) }

// MessageKey is the routing/ordering key of a message.
type MessageKey string

func (m MessageKey) String() string { return string(m) }

// MessagePublisherID identifies a message publisher.
type MessagePublisherID string

func (m MessagePublisherID) String() string { return string(m) }

// MessageSubscriberID identifies a message subscriber.
type MessageSubscriberID string

func (m MessageSubscriberID) String() string { return string(m) }

// WorkerID identifies a consumer worker.
type WorkerID string

func (w WorkerID) String() string { return string(w) }
