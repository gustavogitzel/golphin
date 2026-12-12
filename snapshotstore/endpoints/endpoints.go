// Package endpoints exposes the read-only HTTP endpoints for the snapshot
// store. It uses only the stdlib net/http mux, so an application mounts the
// routes onto its own *http.ServeMux.
package endpoints

import (
	"strconv"

	"github.com/gustavogitzel/golphin"
)

// AggregateVersionHeader is the response header carrying the aggregate version,
const AggregateVersionHeader = "X-Golphin-Aggregate-Version"

// parseVersion parses the optional ?version= query parameter. It returns nil
// when absent, an error when invalid.
func parseVersion(value string) (*golphin.Version, error) {
	if value == "" {
		return nil, nil
	}
	v, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return nil, err
	}
	version := golphin.Version(v)
	return &version, nil
}
