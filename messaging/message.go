package messaging

import (
	"bytes"
	"reflect"
	"time"
)

// MessageReference identifies a message by id and key.
type MessageReference interface {
	ID() MessageID
	Key() MessageKey
}

// SimpleMessageReference is the default MessageReference.
type SimpleMessageReference struct {
	id  MessageID
	key MessageKey
}

// NewSimpleMessageReference builds a SimpleMessageReference.
func NewSimpleMessageReference(id MessageID, key MessageKey) SimpleMessageReference {
	return SimpleMessageReference{id: id, key: key}
}

func (r SimpleMessageReference) ID() MessageID { return r.id }
func (r SimpleMessageReference) Key() MessageKey {
	return r.key
}

// Message is a message flowing through the framework: a reference, a binary
// payload, headers and a timestamp. Payload is a []byte so it is not natively
// comparable; use Equal.
type Message struct {
	Ref       MessageReference
	Payload   []byte
	Headers   MessageHeaders
	Timestamp time.Time
}

// Equal reports whether m and other hold the same value.
func (m Message) Equal(other Message) bool {
	return refEqual(m.Ref, other.Ref) &&
		bytes.Equal(m.Payload, other.Payload) &&
		m.Headers.Equal(other.Headers) &&
		m.Timestamp.Equal(other.Timestamp)
}

func refEqual(a, b MessageReference) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return a.ID() == b.ID() && a.Key() == b.Key()
}

// MessageHeader is a name/value pair attached to a Message.
type MessageHeader struct {
	Name  string
	Value string
}

// MessageHeaders is an immutable collection of headers keyed by name.
type MessageHeaders struct {
	m map[string]MessageHeader
}

// NewMessageHeaders builds MessageHeaders from the given headers. On name
// conflicts the last header wins.
func NewMessageHeaders(headers ...MessageHeader) MessageHeaders {
	return NewMessageHeadersFrom(headers)
}

// NewMessageHeadersFrom builds MessageHeaders from an iterable of headers.
func NewMessageHeadersFrom(headers []MessageHeader) MessageHeaders {
	m := make(map[string]MessageHeader, len(headers))
	for _, h := range headers {
		m[h.Name] = h
	}
	return MessageHeaders{m: m}
}

// Get returns the header with the given name.
func (h MessageHeaders) Get(name string) (MessageHeader, bool) {
	v, ok := h.m[name]
	return v, ok
}

// With returns a copy with header added (replacing the same name).
func (h MessageHeaders) With(header MessageHeader) MessageHeaders {
	out := h.clone()
	out.m[header.Name] = header
	return out
}

// Merge returns a copy with all headers from other merged in (other wins on
// name conflicts).
func (h MessageHeaders) Merge(other MessageHeaders) MessageHeaders {
	out := h.clone()
	for k, v := range other.m {
		out.m[k] = v
	}
	return out
}

// Without returns a copy with the named header removed.
func (h MessageHeaders) Without(name string) MessageHeaders {
	out := h.clone()
	delete(out.m, name)
	return out
}

// WithoutAll returns a copy with the given header names removed.
func (h MessageHeaders) WithoutAll(names ...string) MessageHeaders {
	out := h.clone()
	for _, n := range names {
		delete(out.m, n)
	}
	return out
}

// ToMap returns a copy of the headers keyed by name.
func (h MessageHeaders) ToMap() map[string]MessageHeader {
	out := make(map[string]MessageHeader, len(h.m))
	for k, v := range h.m {
		out[k] = v
	}
	return out
}

// Len returns the number of headers.
func (h MessageHeaders) Len() int { return len(h.m) }

// Equal reports whether h and other hold the same headers.
func (h MessageHeaders) Equal(other MessageHeaders) bool {
	if len(h.m) != len(other.m) {
		return false
	}
	for k, v := range h.m {
		ov, ok := other.m[k]
		if !ok || ov != v {
			return false
		}
	}
	return true
}

func (h MessageHeaders) clone() MessageHeaders {
	out := make(map[string]MessageHeader, len(h.m))
	for k, v := range h.m {
		out[k] = v
	}
	return MessageHeaders{m: out}
}

// MessageError pairs a message reference with the error it produced.
type MessageError struct {
	Ref MessageReference
	Err error
}

// MessageBatchResult aggregates the successful and failed references of a
// batch commit.
type MessageBatchResult struct {
	Successful []MessageReference
	Failed     []MessageError
}

// Merge returns the union of r and other.
func (r MessageBatchResult) Merge(other MessageBatchResult) MessageBatchResult {
	out := MessageBatchResult{
		Successful: make([]MessageReference, 0, len(r.Successful)+len(other.Successful)),
		Failed:     make([]MessageError, 0, len(r.Failed)+len(other.Failed)),
	}
	out.Successful = append(out.Successful, r.Successful...)
	out.Successful = append(out.Successful, other.Successful...)
	out.Failed = append(out.Failed, r.Failed...)
	out.Failed = append(out.Failed, other.Failed...)
	return out
}

// EmptyMessageBatchResult returns an empty MessageBatchResult.
func EmptyMessageBatchResult() MessageBatchResult {
	return MessageBatchResult{}
}

// MessageErrorCounter counts errors by concrete error type. It is immutable:
// Inc returns a new counter.
type MessageErrorCounter struct {
	m map[reflect.Type]int64
}

// NewMessageErrorCounter returns an empty MessageErrorCounter.
func NewMessageErrorCounter() MessageErrorCounter {
	return MessageErrorCounter{m: make(map[reflect.Type]int64)}
}

// IsEmpty reports whether the counter has no entries.
func (c MessageErrorCounter) IsEmpty() bool { return len(c.m) == 0 }

// IncAndGet returns the count of err's type incremented by one, without
// mutating the receiver.
func (c MessageErrorCounter) IncAndGet(err error) int64 {
	return c.m[reflect.TypeOf(err)] + 1
}

// Inc returns a new counter with err's type incremented by one.
func (c MessageErrorCounter) Inc(err error) MessageErrorCounter {
	t := reflect.TypeOf(err)
	next := make(map[reflect.Type]int64, len(c.m)+1)
	for k, v := range c.m {
		next[k] = v
	}
	next[t] = c.m[t] + 1
	return MessageErrorCounter{m: next}
}
