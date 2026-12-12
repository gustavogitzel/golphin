package messaging

import (
	"context"
	"testing"
)

func TestWithDefaultHeadersAddsWhenAbsent(t *testing.T) {
	mw := WithDefaultHeaders(
		MessageHeader{Name: "x-trace", Value: "abc"},
		MessageHeader{Name: "x-env", Value: "prod"},
	)
	msg := Message{Headers: NewMessageHeaders(MessageHeader{Name: "x-id", Value: "1"})}

	out, err := mw(baseMessageFunc())(context.Background(), Endpoint("topic"), msg)
	if err != nil {
		t.Fatalf("middleware error = %v", err)
	}

	if got, ok := out.Headers.Get("x-trace"); !ok || got.Value != "abc" {
		t.Fatalf("x-trace = %+v, %v; want abc", got, ok)
	}
	if got, ok := out.Headers.Get("x-env"); !ok || got.Value != "prod" {
		t.Fatalf("x-env = %+v, %v; want prod", got, ok)
	}
	if got, ok := out.Headers.Get("x-id"); !ok || got.Value != "1" {
		t.Fatalf("x-id = %+v, %v; want preserved 1", got, ok)
	}
}

func TestWithDefaultHeadersDoesNotOverwrite(t *testing.T) {
	mw := WithDefaultHeaders(MessageHeader{Name: "x-trace", Value: "default"})
	msg := Message{Headers: NewMessageHeaders(MessageHeader{Name: "x-trace", Value: "existing"})}

	out, err := mw(baseMessageFunc())(context.Background(), Endpoint("topic"), msg)
	if err != nil {
		t.Fatalf("middleware error = %v", err)
	}

	if got, _ := out.Headers.Get("x-trace"); got.Value != "existing" {
		t.Fatalf("x-trace = %q, want existing (default must not overwrite)", got.Value)
	}
}

func TestWithExcludedHeadersRemoves(t *testing.T) {
	mw := WithExcludedHeaders("x-secret", "x-internal")
	msg := Message{Headers: NewMessageHeaders(
		MessageHeader{Name: "x-secret", Value: "s"},
		MessageHeader{Name: "x-internal", Value: "i"},
		MessageHeader{Name: "x-keep", Value: "k"},
	)}

	out, err := mw(baseMessageFunc())(context.Background(), Endpoint("topic"), msg)
	if err != nil {
		t.Fatalf("middleware error = %v", err)
	}

	if _, ok := out.Headers.Get("x-secret"); ok {
		t.Fatal("x-secret must be removed")
	}
	if _, ok := out.Headers.Get("x-internal"); ok {
		t.Fatal("x-internal must be removed")
	}
	if got, ok := out.Headers.Get("x-keep"); !ok || got.Value != "k" {
		t.Fatalf("x-keep = %+v, %v; want k", got, ok)
	}
}

func TestHeaderMiddlewaresCompose(t *testing.T) {
	exclude := WithExcludedHeaders("x-secret")
	addDefault := WithDefaultHeaders(MessageHeader{Name: "x-default", Value: "d"})

	msg := Message{Headers: NewMessageHeaders(
		MessageHeader{Name: "x-secret", Value: "s"},
		MessageHeader{Name: "x-default", Value: "existing"},
	)}

	out, err := exclude(addDefault(baseMessageFunc()))(context.Background(), Endpoint("topic"), msg)
	if err != nil {
		t.Fatalf("composed middleware error = %v", err)
	}

	if _, ok := out.Headers.Get("x-secret"); ok {
		t.Fatal("x-secret must be removed")
	}
	if got, _ := out.Headers.Get("x-default"); got.Value != "existing" {
		t.Fatalf("x-default = %q, want existing", got.Value)
	}
}

func baseMessageFunc() MessageFunc {
	return func(ctx context.Context, endpoint Endpoint, msg Message) (Message, error) {
		return msg, nil
	}
}
