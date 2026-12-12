package messaging

import (
	"context"
	"testing"
)

func TestDefaultHeadersMessageMiddleware(t *testing.T) {
	mw, err := DefaultHeadersMessageMiddleware(NewMessageHeaders(MessageHeader{Name: "default", Value: "d"}))
	if err != nil {
		t.Fatalf("DefaultHeadersMessageMiddleware: %v", err)
	}

	base := MessageFunc(func(ctx context.Context, endpoint Endpoint, msg Message) (Message, error) { return msg, nil })
	decorated, err := mw(base)(context.Background(), "ep", Message{Headers: NewMessageHeaders(MessageHeader{Name: "custom", Value: "c"})})
	if err != nil {
		t.Fatalf("decorate: %v", err)
	}
	if decorated.Headers.Len() != 2 {
		t.Fatalf("Len = %d, want 2", decorated.Headers.Len())
	}
	if got, _ := decorated.Headers.Get("default"); got.Value != "d" {
		t.Fatalf("default = %+v", got)
	}

	// message headers win over defaults
	mw2, _ := DefaultHeadersMessageMiddleware(NewMessageHeaders(MessageHeader{Name: "default", Value: "d"}))
	msg := Message{Headers: NewMessageHeaders(MessageHeader{Name: "default", Value: "override"})}
	got, err := mw2(base)(context.Background(), "ep", msg)
	if err != nil {
		t.Fatal(err)
	}
	if v, _ := got.Headers.Get("default"); v.Value != "override" {
		t.Fatalf("message header must win, got %q", v.Value)
	}
}

func TestDefaultHeadersMessageMiddlewareEmpty(t *testing.T) {
	if _, err := DefaultHeadersMessageMiddleware(NewMessageHeaders()); err == nil {
		t.Fatal("empty default headers must fail")
	}
}

func TestExcludedHeadersMessageMiddleware(t *testing.T) {
	mw, err := ExcludedHeadersMessageMiddleware([]string{"secret"})
	if err != nil {
		t.Fatalf("ExcludedHeadersMessageMiddleware: %v", err)
	}

	base := MessageFunc(func(ctx context.Context, endpoint Endpoint, msg Message) (Message, error) { return msg, nil })
	msg := Message{Headers: NewMessageHeaders(
		MessageHeader{Name: "secret", Value: "s"},
		MessageHeader{Name: "keep", Value: "k"},
	)}
	decorated, err := mw(base)(context.Background(), "ep", msg)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := decorated.Headers.Get("secret"); ok {
		t.Fatal("secret must be removed")
	}
	if _, ok := decorated.Headers.Get("keep"); !ok {
		t.Fatal("keep must remain")
	}
}

func TestExcludedHeadersMessageMiddlewareEmpty(t *testing.T) {
	if _, err := ExcludedHeadersMessageMiddleware(nil); err == nil {
		t.Fatal("empty excluded headers must fail")
	}
}
