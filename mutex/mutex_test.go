package mutex

import (
	"context"
	"errors"
	"testing"
	"time"
)

// --- mock lock ---

type mockLock struct {
	lockResult   LockResult
	lockErr      error
	releaseErr   error
	lockCalls    int
	releaseCalls int
	lastKey      ResourceKey
}

func (m *mockLock) Lock(_ context.Context, key ResourceKey, _ time.Duration) (LockResult, error) {
	m.lockCalls++
	m.lastKey = key
	return m.lockResult, m.lockErr
}

func (m *mockLock) Release(_ context.Context, key ResourceKey, _ LockResult) error {
	m.releaseCalls++
	return m.releaseErr
}

func testResourceKey() ResourceKey {
	return ResourceKey{ID: ResourceID("id-1"), Type: ResourceType("aggregateA"), TransactionID: TransactionID("tx-1")}
}

func TestNewMutexValidation(t *testing.T) {
	if _, err := NewMutex(MutexConfig{}); err == nil {
		t.Fatal("expected error for nil lock")
	}
}

func TestWithLockSuccess(t *testing.T) {
	lock := &mockLock{lockResult: "token"}
	m, err := NewMutex(MutexConfig{Lock: lock})
	if err != nil {
		t.Fatalf("NewMutex: %v", err)
	}

	result, err := WithLock(context.Background(), m, testResourceKey(), time.Minute, func(ctx context.Context) (int, error) {
		return 42, nil
	})
	if err != nil {
		t.Fatalf("WithLock: %v", err)
	}
	if result != 42 {
		t.Fatalf("result = %d, want 42", result)
	}
	if lock.lockCalls != 1 || lock.releaseCalls != 1 {
		t.Fatalf("lock=%d release=%d, want 1/1", lock.lockCalls, lock.releaseCalls)
	}
}

func TestWithLockExecutionError(t *testing.T) {
	lock := &mockLock{lockResult: "token"}
	m, _ := NewMutex(MutexConfig{Lock: lock})

	boom := errors.New("execution boom")
	_, err := WithLock[int](context.Background(), m, testResourceKey(), time.Minute, func(ctx context.Context) (int, error) {
		return 0, boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v, want execution error", err)
	}
	if lock.lockCalls != 1 || lock.releaseCalls != 1 {
		t.Fatalf("lock=%d release=%d, want 1/1 (release must still run)", lock.lockCalls, lock.releaseCalls)
	}
}

func TestWithLockLockError(t *testing.T) {
	boom := LockError{Message: "locked", Cause: errors.New("busy")}
	lock := &mockLock{lockErr: boom}
	m, _ := NewMutex(MutexConfig{Lock: lock})

	_, err := WithLock[int](context.Background(), m, testResourceKey(), time.Minute, func(ctx context.Context) (int, error) {
		return 1, nil
	})
	var le LockError
	if !errors.As(err, &le) {
		t.Fatalf("err = %v, want LockError", err)
	}
	if lock.lockCalls != 1 {
		t.Fatalf("lock=%d, want 1", lock.lockCalls)
	}
	if lock.releaseCalls != 0 {
		t.Fatalf("release=%d, want 0 (no release on lock failure)", lock.releaseCalls)
	}
}

func TestWithLockReleaseErrorSwallowed(t *testing.T) {
	lock := &mockLock{lockResult: "token", releaseErr: ReleaseError{Message: "release failed"}}
	m, _ := NewMutex(MutexConfig{Lock: lock})

	result, err := WithLock(context.Background(), m, testResourceKey(), time.Minute, func(ctx context.Context) (int, error) {
		return 7, nil
	})
	if err != nil {
		t.Fatalf("WithLock: %v (release error must be swallowed)", err)
	}
	if result != 7 {
		t.Fatalf("result = %d, want 7", result)
	}
	if lock.lockCalls != 1 || lock.releaseCalls != 1 {
		t.Fatalf("lock=%d release=%d, want 1/1", lock.lockCalls, lock.releaseCalls)
	}
}

// --- decorator application ---

type recordingMiddleware struct {
	lockCalls    int
	releaseCalls int
}

func (d *recordingMiddleware) onLock(next LockFunc) LockFunc {
	return func(ctx context.Context, resourceKey ResourceKey) (LockResult, error) {
		d.lockCalls++
		return next(ctx, resourceKey)
	}
}

func (d *recordingMiddleware) onRelease(next ReleaseFunc) ReleaseFunc {
	return func(ctx context.Context, resourceKey ResourceKey, lockResult LockResult) error {
		d.releaseCalls++
		return next(ctx, resourceKey, lockResult)
	}
}

func TestWithLockMiddlewaresApplied(t *testing.T) {
	lock := &mockLock{lockResult: "token"}
	rec := &recordingMiddleware{}
	m, _ := NewMutex(MutexConfig{
		Lock: lock,
		Middlewares: []MutexMiddleware{
			{OnLock: rec.onLock, OnRelease: rec.onRelease},
		},
	})

	if _, err := WithLock[int](context.Background(), m, testResourceKey(), time.Minute, func(ctx context.Context) (int, error) {
		return 1, nil
	}); err != nil {
		t.Fatalf("WithLock: %v", err)
	}
	if rec.lockCalls != 1 || rec.releaseCalls != 1 {
		t.Fatalf("decorator lock=%d release=%d, want 1/1", rec.lockCalls, rec.releaseCalls)
	}
}

func TestErrorMessages(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want string
	}{
		{"LockError", LockError{Message: "m1", Cause: errors.New("c1")}, "m1"},
		{"ReleaseError", ReleaseError{Message: "m2", Cause: errors.New("c2")}, "m2"},
		{"UnexpectedError", UnexpectedError{Message: "m3", Cause: errors.New("c3")}, "m3"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := c.err.Error(); got != c.want {
				t.Fatalf("Error() = %q, want %q", got, c.want)
			}
		})
	}
}

func TestErrorUnwrap(t *testing.T) {
	cause := errors.New("cause")
	errs := []error{
		LockError{Message: "m", Cause: cause},
		ReleaseError{Message: "m", Cause: cause},
		UnexpectedError{Message: "m", Cause: cause},
	}
	for _, err := range errs {
		if got := errors.Unwrap(err); got != cause {
			t.Fatalf("Unwrap() = %v, want cause", got)
		}
	}
}

func TestNewResourceKeyAndTransactionID(t *testing.T) {
	if NewTransactionID() == "" {
		t.Fatal("NewTransactionID must not be empty")
	}
	k := NewResourceKey(ResourceID("id-1"), ResourceType("typeA"))
	if k.ID != "id-1" || k.Type != "typeA" {
		t.Fatalf("resource key = %+v", k)
	}
	if k.TransactionID == "" {
		t.Fatal("NewResourceKey must generate a transaction id")
	}
}

func TestResourceKeyString(t *testing.T) {
	k := testResourceKey()
	want := "ResourceKey{id=id-1, type=aggregateA, transactionId=tx-1}"
	if got := k.String(); got != want {
		t.Fatalf("String() = %q, want %q", got, want)
	}
}
