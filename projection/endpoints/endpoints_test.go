package endpoints

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gustavogitzel/golphin/projection"
)

type fakeManager struct {
	replayCalls []projection.SubscriptionName
	statuses    []projection.Status
	err         error
}

func (m *fakeManager) Replay(_ context.Context, name projection.SubscriptionName) error {
	m.replayCalls = append(m.replayCalls, name)
	return m.err
}

func (m *fakeManager) Status(context.Context) ([]projection.Status, error) {
	return m.statuses, m.err
}

func TestReplayEndpoint(t *testing.T) {
	mgr := &fakeManager{}
	mux := http.NewServeMux()
	NewEndpoints(mgr).Register(mux)

	req := httptest.NewRequest(http.MethodPost, "/projections/order-summary/replay", nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusAccepted)
	}
	if len(mgr.replayCalls) != 1 || mgr.replayCalls[0] != "order-summary" {
		t.Fatalf("replay calls = %v, want [order-summary]", mgr.replayCalls)
	}
}

func TestListEndpoint(t *testing.T) {
	mgr := &fakeManager{statuses: []projection.Status{
		{Name: "order-summary", LastGlobalID: 2, Lag: 8, UpdatedAt: time.Time{}},
	}}
	mux := http.NewServeMux()
	NewEndpoints(mgr).Register(mux)

	req := httptest.NewRequest(http.MethodGet, "/projections", nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
	}
	var got []projection.Status
	if err := json.NewDecoder(rec.Body).Decode(&got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(got) != 1 || got[0].Name != "order-summary" || got[0].Lag != 8 {
		t.Fatalf("list = %+v, want single order-summary with lag 8", got)
	}
}

func TestReplayEndpointErrorReturns500(t *testing.T) {
	mgr := &fakeManager{err: projection.ErrSubscriptionNotFound}
	mux := http.NewServeMux()
	NewEndpoints(mgr).Register(mux)

	req := httptest.NewRequest(http.MethodPost, "/projections/unknown/replay", nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusInternalServerError)
	}
}
