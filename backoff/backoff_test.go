package backoff

import (
	"context"
	"testing"
	"time"
)

func TestFixedRetrieve(t *testing.T) {
	b := Fixed(100 * time.Millisecond)
	if b.InitialDelay() != 100*time.Millisecond {
		t.Fatalf("InitialDelay = %v", b.InitialDelay())
	}
	for n := int64(1); n <= 5; n++ {
		if got := b.Retrieve(n); got != 100*time.Millisecond {
			t.Fatalf("Retrieve(%d) = %v, want 100ms", n, got)
		}
	}
}

func TestLinearRetrieve(t *testing.T) {
	b := Linear(10*time.Millisecond, 100*time.Millisecond)
	if got := b.Retrieve(1); got != 10*time.Millisecond {
		t.Fatalf("Retrieve(1) = %v, want 10ms", got)
	}
	if got := b.Retrieve(2); got != 20*time.Millisecond {
		t.Fatalf("Retrieve(2) = %v, want 20ms", got)
	}
	if got := b.Retrieve(100); got != 100*time.Millisecond {
		t.Fatalf("Retrieve(100) = %v, want capped 100ms", got)
	}
}

func TestFibonacciRetrieve(t *testing.T) {
	b := Fibonacci(10*time.Millisecond, 100*time.Millisecond)
	if got := b.Retrieve(1); got != 10*time.Millisecond {
		t.Fatalf("Retrieve(1) = %v, want initial 10ms", got)
	}
	if got := b.Retrieve(501); got != 100*time.Millisecond {
		t.Fatalf("Retrieve(501) = %v, want capped 100ms", got)
	}
}

func TestDelayRespectsCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	b := Fixed(time.Hour)
	if err := b.Delay(ctx, 1); err != context.Canceled {
		t.Fatalf("Delay() error = %v, want context.Canceled", err)
	}
}

func TestDelayCompletes(t *testing.T) {
	for _, b := range []Backoff{
		Fixed(time.Millisecond),
		Linear(time.Millisecond, time.Millisecond),
		Fibonacci(time.Millisecond, time.Millisecond),
	} {
		if err := b.Delay(context.Background(), 1); err != nil {
			t.Fatalf("Delay() error = %v", err)
		}
	}
}

func TestInitialDelays(t *testing.T) {
	if got := Linear(5*time.Millisecond, 100*time.Millisecond).InitialDelay(); got != 5*time.Millisecond {
		t.Fatalf("Linear InitialDelay = %v", got)
	}
	if got := Fibonacci(5*time.Millisecond, 100*time.Millisecond).InitialDelay(); got != 5*time.Millisecond {
		t.Fatalf("Fibonacci InitialDelay = %v", got)
	}
}

func TestRetrieveComputationLimit(t *testing.T) {
	if got := Linear(time.Millisecond, 50*time.Millisecond).Retrieve(501); got != 50*time.Millisecond {
		t.Fatalf("Linear Retrieve(501) = %v, want max", got)
	}
	if got := Fibonacci(time.Millisecond, 50*time.Millisecond).Retrieve(501); got != 50*time.Millisecond {
		t.Fatalf("Fibonacci Retrieve(501) = %v, want max", got)
	}
}

func TestWithJitterStaysWithinRange(t *testing.T) {
	b := WithJitter(Fixed(time.Second), 0.2)
	for i := 0; i < 200; i++ {
		d := b.Retrieve(1)
		if d < 800*time.Millisecond || d > 1200*time.Millisecond {
			t.Fatalf("jittered delay = %v, want within [800ms, 1.2s]", d)
		}
	}
}

func TestWithJitterZeroIsNoop(t *testing.T) {
	b := WithJitter(Fixed(100*time.Millisecond), 0)
	if got := b.Retrieve(1); got != 100*time.Millisecond {
		t.Fatalf("zero jitter delay = %v, want 100ms", got)
	}
}
