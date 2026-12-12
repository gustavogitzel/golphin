package mutex

// LockError occurs when the lock cannot be acquired because the resource is
// already locked (or the consistency level cannot be met).
type LockError struct {
	Message string
	Cause   error
}

func (e LockError) Error() string { return e.Message }
func (e LockError) Unwrap() error { return e.Cause }

// ReleaseError occurs when the lock cannot be fully released.
type ReleaseError struct {
	Message string
	Cause   error
}

func (e ReleaseError) Error() string { return e.Message }
func (e ReleaseError) Unwrap() error { return e.Cause }

// UnexpectedError occurs when an unexpected error happens during lock or
// release (e.g. connections unavailable).
type UnexpectedError struct {
	Message string
	Cause   error
}

func (e UnexpectedError) Error() string { return e.Message }
func (e UnexpectedError) Unwrap() error { return e.Cause }
