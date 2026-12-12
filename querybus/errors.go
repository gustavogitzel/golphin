package querybus

import (
	"errors"
	"fmt"
)

// ErrUnexpectedQuery occurs when a typed handler receives a query of the wrong type.
var ErrUnexpectedQuery = errors.New("unexpected query type")

// QueryDispatcherNotFoundError occurs when no dispatcher matches a query type.
type QueryDispatcherNotFoundError struct {
	QueryType string
}

func (e QueryDispatcherNotFoundError) Error() string {
	return fmt.Sprintf("query dispatcher not found for query type %q", e.QueryType)
}

// QueryHandlerNotFoundError occurs when no handler matches a query type.
type QueryHandlerNotFoundError struct {
	QueryType string
}

func (e QueryHandlerNotFoundError) Error() string {
	return fmt.Sprintf("query handler not found for query type %q", e.QueryType)
}
