package endpoints

import (
	"encoding/json"
	"net/http"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventstore"
)

// EventStoreEndpoints serves the event store read endpoints:
//
//	GET {basePath}/{id}/events?version=N
//
// The event stream is serialized directly as JSON (the events are pure,
// JSON-serializable values), so no converter/serializer is injected by the
// application.
type EventStoreEndpoints[ID golphin.AggregateID, E golphin.Event] struct {
	basePath string
	metadata golphin.AggregateMetadata
	registry *eventstore.EventStoreRegistry
}

// EventStoreEndpointsConfig configures an EventStoreEndpoints handler.
type EventStoreEndpointsConfig[ID golphin.AggregateID, E golphin.Event] struct {
	BasePath string
	Metadata golphin.AggregateMetadata
	Registry *eventstore.EventStoreRegistry
}

// NewEventStoreEndpoints builds and validates the event store endpoints handler.
func NewEventStoreEndpoints[ID golphin.AggregateID, E golphin.Event](cfg EventStoreEndpointsConfig[ID, E]) (*EventStoreEndpoints[ID, E], error) {
	if cfg.BasePath == "" {
		return nil, errRequired("basePath")
	}
	if cfg.Registry == nil {
		return nil, errRequired("registry")
	}
	return &EventStoreEndpoints[ID, E]{
		basePath: cfg.BasePath,
		metadata: cfg.Metadata,
		registry: cfg.Registry,
	}, nil
}

// Register mounts the event store routes onto the mux.
func (e *EventStoreEndpoints[ID, E]) Register(mux golphin.Mux) {
	pattern := "GET " + e.basePath + "/{id}/events"
	mux.HandleFunc(pattern, e.loadEventStream)
}

// loadEventStream handles GET {basePath}/{id}/events?version=N.
func (e *EventStoreEndpoints[ID, E]) loadEventStream(w http.ResponseWriter, r *http.Request) {
	idStr := r.PathValue("id")
	id, ok := e.metadata.IDFactory(idStr).(ID)
	if !ok {
		http.Error(w, "invalid aggregate id", http.StatusBadRequest)
		return
	}

	version, err := parseVersion(r.URL.Query().Get("version"))
	if err != nil {
		http.Error(w, "invalid version", http.StatusBadRequest)
		return
	}

	var stream golphin.EventStream[ID, E]
	if version != nil {
		stream, err = eventstore.RegistryLoadEventStreamUpToVersion[ID, E](r.Context(), e.registry, id, *version)
	} else {
		stream, err = eventstore.RegistryLoadEventStream[ID, E](r.Context(), e.registry, id)
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	// When a version is requested, the stream is only returned if it reaches
	// that exact version .
	if version != nil && !streamReachesVersion(stream, *version) {
		http.NotFound(w, r)
		return
	}
	if stream.TotalEvents() == 0 {
		http.NotFound(w, r)
		return
	}

	data, err := json.Marshal(flattenEvents(stream))
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	latest := stream.Versions()[len(stream.Versions())-1].Version
	w.Header().Set(AggregateVersionHeader, latest.String())
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(data)
}

// streamReachesVersion reports whether the stream's latest version equals the
// target version.
func streamReachesVersion[ID golphin.AggregateID, E golphin.Event](stream golphin.EventStream[ID, E], version golphin.Version) bool {
	if stream.TotalEvents() == 0 {
		return false
	}
	versions := stream.Versions()
	return versions[len(versions)-1].Version == version
}

// flattenEvents flattens the stream versions into a single ordered event slice.
func flattenEvents[ID golphin.AggregateID, E golphin.Event](stream golphin.EventStream[ID, E]) []E {
	var out []E
	for _, esv := range stream.Versions() {
		out = append(out, esv.Events...)
	}
	return out
}
