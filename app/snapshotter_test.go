package app

import (
	"context"
	"strings"
	"testing"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/config"
	"github.com/gustavogitzel/golphin/snapshotter"
)

// --- minimal fake aggregate identity / root / repository ---

type fakeSnapshotID string

func (id fakeSnapshotID) String() string        { return string(id) }
func (id fakeSnapshotID) AggregateType() string { return "fake" }

type fakeSnapshotRoot struct{ id string }

func (r fakeSnapshotRoot) ID() fakeSnapshotID { return fakeSnapshotID(r.id) }

var _ golphin.AggregateRoot[fakeSnapshotID] = fakeSnapshotRoot{}

type fakeAggregateRepository struct{}

func (r fakeAggregateRepository) Load(context.Context, fakeSnapshotID) (golphin.AggregateInstance[fakeSnapshotID, fakeSnapshotRoot], error) {
	return golphin.AggregateInstance[fakeSnapshotID, fakeSnapshotRoot]{}, nil
}

func (r fakeAggregateRepository) LoadVersion(context.Context, fakeSnapshotID, golphin.Version) (golphin.AggregateInstance[fakeSnapshotID, fakeSnapshotRoot], error) {
	return golphin.AggregateInstance[fakeSnapshotID, fakeSnapshotRoot]{}, nil
}

func TestRegisterAggregateRepositoryRegistersThresholdFactory(t *testing.T) {
	c := &Components{snapshotThresholdFactories: map[string]func(int) (snapshotter.Threshold, error){}}

	c.RegisterAggregateRepository[fakeSnapshotID, fakeSnapshotRoot]("fake", fakeAggregateRepository{})

	factory, ok := c.snapshotThresholdFactories["fake"]
	if !ok {
		t.Fatal(`expected a threshold factory registered under name "fake"`)
	}
	th, err := factory(5)
	if err != nil {
		t.Fatalf("factory: %v", err)
	}
	if th.AggregateName != "fake" {
		t.Fatalf("AggregateName = %q, want %q", th.AggregateName, "fake")
	}
	if th.Value != 5 {
		t.Fatalf("Value = %d, want 5", th.Value)
	}
}

func TestNewSnapshotterUnknownAggregateType(t *testing.T) {
	c := &Components{
		Config: config.Config{
			Golphin: config.GolphinConfig{
				Snapshotter: config.SnapshotterConfig{
					Thresholds: []config.SnapshotterThresholdConfig{
						{AggregateType: "order", Threshold: 5},
					},
				},
			},
		},
		snapshotThresholdFactories: map[string]func(int) (snapshotter.Threshold, error){},
	}

	_, err := c.NewSnapshotter()
	if err == nil {
		t.Fatal("expected error for unregistered aggregate type")
	}
	if !strings.Contains(err.Error(), "order") {
		t.Fatalf("error %q does not mention aggregate type %q", err, "order")
	}
}

func TestRegisterSnapshotterEndpointsRequiresSnapshotter(t *testing.T) {
	c := &Components{}

	err := c.RegisterSnapshotterEndpoints[fakeSnapshotID]()
	if err == nil {
		t.Fatal("expected error for nil snapshotter")
	}
	if !strings.Contains(err.Error(), "NewSnapshotter") {
		t.Fatalf("error %q does not mention NewSnapshotter", err)
	}
}
