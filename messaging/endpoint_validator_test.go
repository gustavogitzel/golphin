package messaging

import (
	"context"
	"errors"
	"testing"
	"time"
)

type stubValidatorClient struct {
	calls int
}

func (c *stubValidatorClient) Validate(context.Context, Endpoint) error {
	c.calls++
	return nil
}

func (c *stubValidatorClient) Close() error { return nil }

func TestEndpointValidator(t *testing.T) {
	client := &stubValidatorClient{}
	v := NewEndpointValidator(client)

	if err := v.Validate(context.Background(), "ep"); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if client.calls != 1 {
		t.Fatalf("calls = %d, want 1", client.calls)
	}
}

func TestEndpointValidatorMiddleware(t *testing.T) {
	client := &stubValidatorClient{}
	order := []string{}
	mw := func(next ValidateFunc) ValidateFunc {
		return func(ctx context.Context, endpoint Endpoint) error {
			order = append(order, "before")
			err := next(ctx, endpoint)
			order = append(order, "after")
			return err
		}
	}
	v := NewEndpointValidator(client, mw)

	if err := v.Validate(context.Background(), "ep"); err != nil {
		t.Fatal(err)
	}
	if len(order) != 2 || order[0] != "before" || order[1] != "after" {
		t.Fatalf("order = %v", order)
	}
}

func TestCachedEndpointValidatorMiddleware(t *testing.T) {
	client := &stubValidatorClient{}
	mw := CachedEndpointValidatorMiddleware(time.Hour)
	base := ValidateFunc(func(ctx context.Context, endpoint Endpoint) error {
		return client.Validate(ctx, endpoint)
	})
	wrapped := mw(base)

	for i := 0; i < 3; i++ {
		if err := wrapped(context.Background(), "ep"); err != nil {
			t.Fatal(err)
		}
	}
	if client.calls != 1 {
		t.Fatalf("calls = %d, want 1 (cached)", client.calls)
	}
}

func TestCachedEndpointValidatorDoesNotCacheErrors(t *testing.T) {
	client := &stubValidatorClient{}
	mw := CachedEndpointValidatorMiddleware(time.Hour)
	base := ValidateFunc(func(ctx context.Context, endpoint Endpoint) error {
		client.calls++
		return errors.New("invalid")
	})
	wrapped := mw(base)

	for i := 0; i < 2; i++ {
		if err := wrapped(context.Background(), "ep"); err == nil {
			t.Fatal("expected error")
		}
	}
	if client.calls != 2 {
		t.Fatalf("calls = %d, want 2 (errors not cached)", client.calls)
	}
}
