package tracing

import "github.com/gustavogitzel/golphin/messaging"

// headersCarrier adapts messaging.MessageHeaders to the OpenTelemetry
// propagation.TextMapCarrier, so the W3C TraceContext propagator can read and
// write trace headers on a message.
type headersCarrier struct {
	headers messaging.MessageHeaders
}

func (c *headersCarrier) Get(key string) string {
	if h, ok := c.headers.Get(key); ok {
		return h.Value
	}
	return ""
}

func (c *headersCarrier) Set(key, value string) {
	c.headers = c.headers.With(messaging.MessageHeader{Name: key, Value: value})
}

func (c *headersCarrier) Keys() []string {
	m := c.headers.ToMap()
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	return keys
}
