package scylla

import (
	"context"

	"github.com/gocql/gocql"
)

// Session is the minimal subset of the gocql session surface the repository
// depends on. It is satisfied by the in-memory fakes used in tests and, through
// NewSession, by *gocql.Session.
type Session interface {
	Query(stmt string, values ...interface{}) Query
}

// Query is the minimal subset of gocql.Query the repository depends on.
type Query interface {
	WithContext(ctx context.Context) Query
	Scan(dest ...interface{}) error
	Iter() Iter
	MapScanCAS(dest map[string]interface{}) (bool, error)
}

// Iter is the minimal subset of gocql.Iter the repository depends on.
type Iter interface {
	Scan(dest ...interface{}) bool
	Close() error
}

// NewSession adapts a *gocql.Session into the Session seam. It is the
// production adapter; tests provide their own in-memory implementation.
func NewSession(s *gocql.Session) Session {
	return sessionAdapter{s: s}
}

type sessionAdapter struct {
	s *gocql.Session
}

func (a sessionAdapter) Query(stmt string, values ...interface{}) Query {
	return queryAdapter{q: a.s.Query(stmt, values...)}
}

type queryAdapter struct {
	q *gocql.Query
}

func (a queryAdapter) WithContext(ctx context.Context) Query {
	return queryAdapter{q: a.q.WithContext(ctx)}
}

func (a queryAdapter) Scan(dest ...interface{}) error { return a.q.Scan(dest...) }

func (a queryAdapter) Iter() Iter { return iterAdapter{i: a.q.Iter()} }

func (a queryAdapter) MapScanCAS(dest map[string]interface{}) (bool, error) {
	return a.q.MapScanCAS(dest)
}

type iterAdapter struct {
	i *gocql.Iter
}

func (a iterAdapter) Scan(dest ...interface{}) bool { return a.i.Scan(dest...) }
func (a iterAdapter) Close() error                  { return a.i.Close() }

// Compile-time interface compliance: the adapter chain satisfies the seam.
var _ Session = sessionAdapter{}
