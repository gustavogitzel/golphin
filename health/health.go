// Package health provides structured liveness/readiness checks and their HTTP
// endpoints. A Checker is a named health probe (e.g. the Postgres ping or the
// Redis ping); a Health aggregates them and exposes the Kubernetes-style
// GET /health/live and GET /health/ready handlers.
//
//   - /health/live reports whether the process is alive (it responded) — it never
//     depends on external components, so it does not flap when a dependency goes
//     down.
//   - /health/ready reports whether every registered check passes, returning 503
//     when any dependency is unavailable.
package health

import (
	"context"
	"encoding/json"
	"net/http"

	"github.com/gustavogitzel/golphin"
)

// Checker is a named health probe.
type Checker interface {
	Name() string
	Check(ctx context.Context) error
}

// CheckerFunc adapts a function to a Checker.
type CheckerFunc func(ctx context.Context) error

// Check implements Checker.
func (f CheckerFunc) Check(ctx context.Context) error { return f(ctx) }

// namedChecker is a Checker with a fixed name.
type namedChecker struct {
	name  string
	check func(ctx context.Context) error
}

// Name implements Checker.
func (c namedChecker) Name() string { return c.name }

// Check implements Checker.
func (c namedChecker) Check(ctx context.Context) error { return c.check(ctx) }

// Named returns a Checker with the given name.
func Named(name string, check func(ctx context.Context) error) Checker {
	return namedChecker{name: name, check: check}
}

// Health aggregates the checks and serves the live/ready endpoints.
type Health struct {
	checks []Checker
}

// New builds a Health with the given checks.
func New(checks ...Checker) *Health {
	return &Health{checks: checks}
}

// Add registers more checks.
func (h *Health) Add(checks ...Checker) *Health {
	h.checks = append(h.checks, checks...)
	return h
}

// Register mounts the live/ready handlers onto the mux.
func (h *Health) Register(mux golphin.Mux) {
	mux.HandleFunc("GET /health/live", h.handleLive)
	mux.HandleFunc("GET /health/ready", h.handleReady)
}

// Handler returns an http.Handler serving /health/live and /health/ready, for
// registration into a caller-supplied router (framework-agnostic usage). Prefer
// Register when the framework owns the mux.
func (h *Health) Handler() http.Handler {
	mux := http.NewServeMux()
	h.Register(mux)
	return mux
}

func (h *Health) handleLive(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
}

// checkResult is the per-check status serialized by /health/ready.
type checkResult struct {
	Name   string `json:"name"`
	Status string `json:"status"`
	Error  string `json:"error,omitempty"`
}

func (h *Health) handleReady(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	results := make([]checkResult, 0, len(h.checks))
	ready := true
	for _, c := range h.checks {
		res := checkResult{Name: c.Name(), Status: "ok"}
		if err := c.Check(ctx); err != nil {
			res.Status = "unavailable"
			res.Error = err.Error()
			ready = false
		}
		results = append(results, res)
	}

	status := "ok"
	code := http.StatusOK
	if !ready {
		status = "unavailable"
		code = http.StatusServiceUnavailable
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]any{"status": status, "checks": results})
}
