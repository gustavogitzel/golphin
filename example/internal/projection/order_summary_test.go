package projection

import (
	"testing"

	"github.com/gustavogitzel/golphin"
	orderdomain "github.com/gustavogitzel/golphin/example/internal/domain/order"
)

func esv(v int64, events ...orderdomain.OrderEvent) golphin.EventStreamVersion[orderdomain.OrderID, orderdomain.OrderEvent] {
	// Derive the aggregate id from the first event so a version's id always
	// matches its events (required for multi-aggregate read-model tests).
	id := orderdomain.OrderID("order-1")
	if len(events) > 0 {
		id = events[0].AggregateID().(orderdomain.OrderID)
	}
	return golphin.EventStreamVersion[orderdomain.OrderID, orderdomain.OrderEvent]{
		AggregateID: id,
		Version:     golphin.Version(v),
		Events:      events,
	}
}

// TestFoldPreservesAmountAcrossPaidAndCancelled verifies the fold keeps fields
// the later events don't carry (amount set by OrderCreated survives Paid and
// Cancelled).
func TestFoldPreservesAmountAcrossPaidAndCancelled(t *testing.T) {
	created := orderdomain.NewOrderCreated("order-1", "cust-a", 100)
	s1 := fold(Summary{}, esv(1, created))
	if s1.Status != "created" || s1.CustomerID != "cust-a" || s1.Amount != 100 || s1.LastVersion != 1 {
		t.Fatalf("fold(Created) = %+v, want created/cust-a/100/v1", s1)
	}

	paid := orderdomain.NewOrderPaid("order-1", "cust-a")
	s2 := fold(s1, esv(2, paid))
	if s2.Status != "paid" || s2.Amount != 100 || s2.LastVersion != 2 {
		t.Fatalf("fold(Paid) = %+v, want paid with preserved amount 100, v2", s2)
	}

	cancelled := orderdomain.NewOrderCancelled("order-1", "cust-a")
	s3 := fold(s2, esv(3, cancelled))
	if s3.Status != "cancelled" || s3.Amount != 100 || s3.LastVersion != 3 {
		t.Fatalf("fold(Cancelled) = %+v, want cancelled with preserved amount 100, v3", s3)
	}
}

// TestFoldStampsVersionOnNonCreatedEvent verifies the fold stamps the version
// even for events that don't set customer/amount (e.g. a Paid event on a fresh
// base summary leaves those fields empty, as it should).
func TestFoldStampsVersionOnNonCreatedEvent(t *testing.T) {
	got := fold(Summary{}, esv(7, orderdomain.NewOrderPaid("order-1", "cust-a")))
	if got.LastVersion != 7 || got.Status != "paid" {
		t.Fatalf("fold() = %+v, want version 7 and status paid", got)
	}
	if got.AggregateID != "order-1" {
		t.Fatalf("fold() AggregateID = %q, want order-1", got.AggregateID)
	}
}
