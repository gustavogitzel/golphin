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
	Exec() error
	Scan(dest ...interface{}) error
	MapScanCAS(dest map[string]interface{}) (bool, error)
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

func (a queryAdapter) Exec() error { return a.q.Exec() }

func (a queryAdapter) Scan(dest ...interface{}) error { return a.q.Scan(dest...) }

func (a queryAdapter) MapScanCAS(dest map[string]interface{}) (bool, error) {
	return a.q.MapScanCAS(dest)
}

// Compile-time interface compliance: the adapter chain satisfies the seam.
var _ Session = sessionAdapter{}
