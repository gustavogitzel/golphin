// Package endpoints exposes the projection admin HTTP surface: replay a
// subscription from zero and list each subscription's checkpoint/lag status.
package endpoints

import (
	"encoding/json"
	"net/http"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/projection"
)

// Endpoints holds the projection admin dependencies.
type Endpoints struct {
	manager projection.ManagerAdmin
}

// NewEndpoints builds the projection admin endpoints.
func NewEndpoints(manager projection.ManagerAdmin) *Endpoints {
	return &Endpoints{manager: manager}
}

// Register mounts the projection admin routes onto the mux.
func (e *Endpoints) Register(mux golphin.Mux) {
	mux.HandleFunc("POST /projections/{name}/replay", e.replay)
	mux.HandleFunc("GET /projections", e.list)
}

// replay handles POST /projections/{name}/replay.
func (e *Endpoints) replay(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if name == "" {
		http.Error(w, "missing subscription name", http.StatusBadRequest)
		return
	}
	if err := e.manager.Replay(r.Context(), projection.SubscriptionName(name)); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusAccepted)
}

// list handles GET /projections.
func (e *Endpoints) list(w http.ResponseWriter, r *http.Request) {
	statuses, err := e.manager.Status(r.Context())
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(statuses)
}
