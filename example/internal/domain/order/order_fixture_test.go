package order

import (
	"testing"

	"github.com/gustavogitzel/golphin/golphintest"
)

// TestAggregateFixturePay uses the golphintest fixture against the real Order
// aggregate: given a created order, paying it emits OrderPaid and mutates the
// state — without the replay/reset/drain boilerplate.
func TestAggregateFixturePay(t *testing.T) {
	golphintest.NewAggregateFixture[OrderID, OrderEvent, Order](t, func() Order { return Order{} }).
		Given(NewOrderCreated("order-1", "cust-a", 100)).
		When(func(o Order) Order { return o.Pay() }).
		ExpectEvents(NewOrderPaid("order-1", "cust-a")).
		ExpectState(func(o Order) error {
			if o.Status != "paid" {
				t.Errorf("status = %q, want paid", o.Status)
			}
			if o.Amount != 100 {
				t.Errorf("amount = %d, want 100", o.Amount)
			}
			return nil
		})
}

// TestAggregateFixtureCancelChainsWhenAndExpectState exercises the chained flow:
// created → paid → cancelled.
func TestAggregateFixtureCancel(t *testing.T) {
	fixture := golphintest.NewAggregateFixture[OrderID, OrderEvent, Order](t, func() Order { return Order{} }).
		Given(NewOrderCreated("order-1", "cust-a", 100), NewOrderPaid("order-1", "cust-a"))

	fixture.When(func(o Order) Order { return o.Cancel() }).
		ExpectEvents(NewOrderCancelled("order-1", "cust-a")).
		ExpectState(func(o Order) error {
			if o.Status != "cancelled" {
				t.Errorf("status = %q, want cancelled", o.Status)
			}
			return nil
		})
}
