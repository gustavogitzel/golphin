package endpoints

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/snapshotter"
)

// testID is a minimal aggregate id for exercising the generic endpoint.
type testID string

func (id testID) String() string { return string(id) }

func TestNewSnapshotterEndpointsValidation(t *testing.T) {
	t.Run("empty base path", func(t *testing.T) {
		_, err := NewSnapshotterEndpoints[testID](SnapshotterEndpointsConfig[testID]{
			BasePath:    "",
			Metadata:    golphin.AggregateMetadata{},
			Snapshotter: &snapshotter.Snapshotter{},
		})
		if err == nil {
			t.Fatal("expected error for empty base path")
		}
	})
	t.Run("nil snapshotter", func(t *testing.T) {
		_, err := NewSnapshotterEndpoints[testID](SnapshotterEndpointsConfig[testID]{
			BasePath:    "/orders",
			Metadata:    golphin.AggregateMetadata{},
			Snapshotter: nil,
		})
		if err == nil {
			t.Fatal("expected error for nil snapshotter")
		}
	})
}

func TestStatusForError(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want int
	}{
		{
			name: "unknown aggregate",
			err:  golphin.AggregateMetadataNotFoundError{Name: "order"},
			want: http.StatusNotFound,
		},
		{
			name: "threshold not found",
			err:  snapshotter.ThresholdNotFoundError{AggregateName: "order"},
			want: http.StatusNotFound,
		},
		{
			name: "generic error",
			err:  errors.New("boom"),
			want: http.StatusInternalServerError,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := statusForError(tt.err); got != tt.want {
				t.Fatalf("statusForError = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestSnapshotterEndpointsRegister(t *testing.T) {
	mux := http.NewServeMux()
	ep, err := NewSnapshotterEndpoints[testID](SnapshotterEndpointsConfig[testID]{
		BasePath:    "/orders",
		Metadata:    golphin.AggregateMetadata{},
		Snapshotter: &snapshotter.Snapshotter{},
	})
	if err != nil {
		t.Fatalf("NewSnapshotterEndpoints: %v", err)
	}
	ep.Register(mux)

	// A GET against the POST-only route is rejected by the mux with 405,
	// proving the route is mounted with the correct method and path.
	req := httptest.NewRequest(http.MethodGet, "/orders/o1/snapshot", nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d, want 405", rec.Code)
	}
}
