package endpoints

import (
	"encoding/json"
	"net/http"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/snapshotstore"
)

// SnapshotStoreEndpoints serves the snapshot store read endpoint:
//
//	GET {basePath}/{id}/snapshot?version=N
//
// The snapshot root is serialized directly as JSON (the root is a pure,
// JSON-serializable value), so no converter/serializer is injected by the
// application.
type SnapshotStoreEndpoints[ID golphin.AggregateID, A golphin.AggregateRoot[ID]] struct {
	basePath string
	metadata golphin.AggregateMetadata
	registry *snapshotstore.SnapshotStoreRegistry
}

// SnapshotStoreEndpointsConfig configures a SnapshotStoreEndpoints handler.
type SnapshotStoreEndpointsConfig[ID golphin.AggregateID, A golphin.AggregateRoot[ID]] struct {
	BasePath string
	Metadata golphin.AggregateMetadata
	Registry *snapshotstore.SnapshotStoreRegistry
}

// NewSnapshotStoreEndpoints builds and validates the snapshot store endpoints
// handler.
func NewSnapshotStoreEndpoints[ID golphin.AggregateID, A golphin.AggregateRoot[ID]](cfg SnapshotStoreEndpointsConfig[ID, A]) (*SnapshotStoreEndpoints[ID, A], error) {
	if cfg.BasePath == "" {
		return nil, errRequired("basePath")
	}
	if cfg.Registry == nil {
		return nil, errRequired("registry")
	}
	return &SnapshotStoreEndpoints[ID, A]{
		basePath: cfg.BasePath,
		metadata: cfg.Metadata,
		registry: cfg.Registry,
	}, nil
}

// Register mounts the snapshot store route onto the mux.
func (s *SnapshotStoreEndpoints[ID, A]) Register(mux golphin.Mux) {
	pattern := "GET " + s.basePath + "/{id}/snapshot"
	mux.HandleFunc(pattern, s.findSnapshot)
}

// findSnapshot handles GET {basePath}/{id}/snapshot?version=N.
func (s *SnapshotStoreEndpoints[ID, A]) findSnapshot(w http.ResponseWriter, r *http.Request) {
	idStr := r.PathValue("id")
	id, ok := s.metadata.IDFactory(idStr).(ID)
	if !ok {
		http.Error(w, "invalid aggregate id", http.StatusBadRequest)
		return
	}

	version, err := parseVersion(r.URL.Query().Get("version"))
	if err != nil {
		http.Error(w, "invalid version", http.StatusBadRequest)
		return
	}

	var snapshot *golphin.AggregateSnapshot[ID, A]
	if version != nil {
		snapshot, err = snapshotstore.RegistryFindSnapshot[ID, A](r.Context(), s.registry, id, *version)
	} else {
		snapshot, err = snapshotstore.RegistryFindLatestSnapshot[ID, A](r.Context(), s.registry, id)
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if snapshot == nil {
		http.NotFound(w, r)
		return
	}

	data, err := json.Marshal(snapshot.Root)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set(AggregateVersionHeader, snapshot.Version.String())
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(data)
}
