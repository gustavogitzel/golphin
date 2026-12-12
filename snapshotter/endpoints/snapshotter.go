// Package endpoints exposes the HTTP endpoint that triggers an aggregate
// snapshot. It uses only the
// stdlib net/http mux, so an application mounts the route onto its own
// *http.ServeMux.
package endpoints

import (
	"errors"
	"net/http"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/snapshotter"
)

// SnapshotterEndpoints serves the snapshotter trigger endpoint:
//
//	POST {basePath}/{id}/snapshot
//
// Like the store endpoints, it is generic over the aggregate id type: the
// application supplies the concrete id type, and the handler validates the id
// against it. The underlying Snapshotter remains type-erased.
type SnapshotterEndpoints[ID golphin.AggregateID] struct {
	basePath    string
	metadata    golphin.AggregateMetadata
	snapshotter *snapshotter.Snapshotter
}

// SnapshotterEndpointsConfig configures a SnapshotterEndpoints handler.
type SnapshotterEndpointsConfig[ID golphin.AggregateID] struct {
	BasePath    string
	Metadata    golphin.AggregateMetadata
	Snapshotter *snapshotter.Snapshotter
}

// NewSnapshotterEndpoints builds and validates the snapshotter endpoints
// handler.
func NewSnapshotterEndpoints[ID golphin.AggregateID](cfg SnapshotterEndpointsConfig[ID]) (*SnapshotterEndpoints[ID], error) {
	if cfg.BasePath == "" {
		return nil, errRequired("basePath")
	}
	if cfg.Snapshotter == nil {
		return nil, errRequired("snapshotter")
	}
	return &SnapshotterEndpoints[ID]{
		basePath:    cfg.BasePath,
		metadata:    cfg.Metadata,
		snapshotter: cfg.Snapshotter,
	}, nil
}

// Register mounts the snapshotter trigger route onto the mux.
func (s *SnapshotterEndpoints[ID]) Register(mux golphin.Mux) {
	pattern := "POST " + s.basePath + "/{id}/snapshot"
	mux.HandleFunc(pattern, s.snapshot)
}

// snapshot handles POST {basePath}/{id}/snapshot.
func (s *SnapshotterEndpoints[ID]) snapshot(w http.ResponseWriter, r *http.Request) {
	idStr := r.PathValue("id")
	id, ok := s.metadata.IDFactory(idStr).(ID)
	if !ok {
		http.Error(w, "invalid aggregate id", http.StatusBadRequest)
		return
	}

	if err := s.snapshotter.TakeSnapshotIfNeeded(r.Context(), id); err != nil {
		http.Error(w, err.Error(), statusForError(err))
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// statusForError maps a snapshotter error to an HTTP status code:
//   - unknown aggregate (AggregateMetadataNotFoundError) → 404
//   - no threshold for the aggregate (ThresholdNotFoundError) → 404
//   - any other error → 500
func statusForError(err error) int {
	var notFound golphin.AggregateMetadataNotFoundError
	if errors.As(err, &notFound) {
		return http.StatusNotFound
	}
	var thresholdNotFound snapshotter.ThresholdNotFoundError
	if errors.As(err, &thresholdNotFound) {
		return http.StatusNotFound
	}
	return http.StatusInternalServerError
}
