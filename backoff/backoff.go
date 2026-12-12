// Package backoff provides delay strategies for retry loops.
package backoff

import (
	"context"
	"math"
	"math/rand"
	"time"
)

// Backoff computes how long to wait before the next attempt and can wait
// respecting context cancellation.
type Backoff interface {
	// InitialDelay returns the delay of the first attempt.
	InitialDelay() time.Duration
	// Retrieve returns the delay of the n-th attempt (1-based).
	Retrieve(n int64) time.Duration
	// Delay waits the n-th attempt delay, returning early if ctx is cancelled.
	Delay(ctx context.Context, n int64) error
}

const computationLimit = int64(500)

// Fixed returns a backoff with a constant delay.
func Fixed(initial time.Duration) Backoff { return fixed{initial: initial} }

type fixed struct{ initial time.Duration }

func (f fixed) InitialDelay() time.Duration  { return f.initial }
func (f fixed) Retrieve(int64) time.Duration { return f.initial }
func (f fixed) Delay(ctx context.Context, _ int64) error {
	return delay(ctx, f.initial)
}

// Linear returns a backoff that grows linearly with the attempt: initial*n,
// capped at max.
func Linear(initial, max time.Duration) Backoff { return linear{initial: initial, max: max} }

type linear struct {
	initial time.Duration
	max     time.Duration
}

func (l linear) InitialDelay() time.Duration { return l.initial }

func (l linear) Retrieve(n int64) time.Duration {
	if n > computationLimit {
		return l.max
	}
	d := time.Duration(float64(l.initial) * float64(n))
	if d > l.max {
		return l.max
	}
	return d
}

func (l linear) Delay(ctx context.Context, n int64) error {
	return delay(ctx, l.Retrieve(n))
}

// Fibonacci returns a backoff that grows like the Fibonacci sequence,
// starting at initial and capped at max.
func Fibonacci(initial, max time.Duration) Backoff {
	return fibonacci{initial: initial, max: max}
}

type fibonacci struct {
	initial time.Duration
	max     time.Duration
}

func (f fibonacci) InitialDelay() time.Duration { return f.initial }

func (f fibonacci) Retrieve(n int64) time.Duration {
	if n > computationLimit {
		return f.max
	}
	const phi = 1.6180339
	d := time.Duration(float64(f.initial) * (math.Pow(phi, float64(n)) / math.Sqrt(5)))
	if d < f.initial {
		return f.initial
	}
	if d > f.max {
		return f.max
	}
	return d
}

func (f fibonacci) Delay(ctx context.Context, n int64) error {
	return delay(ctx, f.Retrieve(n))
}

func delay(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// WithJitter wraps a Backoff with a ±jitter factor (0..1) applied uniformly to
// every retrieved delay, so many consumers retrying in lockstep (a thundering
// herd after a shared dependency outage) spread out. jitter is clamped to [0,1];
// a value of 0 leaves the backoff unchanged.
func WithJitter(b Backoff, jitter float64) Backoff {
	if jitter < 0 {
		jitter = 0
	}
	if jitter > 1 {
		jitter = 1
	}
	return jittered{backoff: b, jitter: jitter}
}

type jittered struct {
	backoff Backoff
	jitter  float64
}

func (j jittered) InitialDelay() time.Duration { return j.jitterDelay(j.backoff.InitialDelay()) }
func (j jittered) Retrieve(n int64) time.Duration {
	return j.jitterDelay(j.backoff.Retrieve(n))
}
func (j jittered) Delay(ctx context.Context, n int64) error {
	return delay(ctx, j.Retrieve(n))
}

// jitterDelay applies a uniform factor in [1-jitter, 1+jitter] to d. A zero or
// non-positive delay is returned unchanged (nothing to jitter).
func (j jittered) jitterDelay(d time.Duration) time.Duration {
	if j.jitter <= 0 || d <= 0 {
		return d
	}
	factor := 1 - j.jitter + 2*j.jitter*rand.Float64()
	return time.Duration(float64(d) * factor)
}
