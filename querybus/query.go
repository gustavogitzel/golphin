package querybus

import "time"

// Query is the base (non-generic) interface for every query.
// Queries are NOT routed by a string: registries route by reflect.Type
// (see WithHandler[Q]). The concrete query type in the user's domain keeps the
// strong result type (e.g. Order).
type Query interface{}

// DispatchedQuery wraps a query with its dispatch time.
type DispatchedQuery struct {
	Query        Query
	DispatchedOn time.Time
}

// HandledQuery wraps a DispatchedQuery with the handling time.
type HandledQuery struct {
	Dispatched DispatchedQuery
	HandledOn  time.Time
}

// Handled wraps the dispatched query with the current handling time.
func (d DispatchedQuery) Handled() HandledQuery {
	return HandledQuery{Dispatched: d, HandledOn: time.Now()}
}
