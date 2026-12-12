package order

import (
	"testing"

	"github.com/hamba/avro/v2"

	orderdomain "github.com/gustavogitzel/golphin/example/internal/domain/order"
	"github.com/gustavogitzel/golphin/serialization"
)

func TestEventStreamRoundTrip(t *testing.T) {
	// Event schemas must be parsed first so the union branches resolve by name
	// (this is exactly the order NewAvroConverterRegistry uses).
	if _, err := schemaVersionRegistry(OrderCreatedSchema, serialization.FullTransitive); err != nil {
		t.Fatalf("OrderCreatedSchema: %v", err)
	}
	if _, err := schemaVersionRegistry(OrderPaidSchema, serialization.FullTransitive); err != nil {
		t.Fatalf("OrderPaidSchema: %v", err)
	}
	if _, err := schemaVersionRegistry(OrderCancelledSchema, serialization.FullTransitive); err != nil {
		t.Fatalf("OrderCancelledSchema: %v", err)
	}

	created := orderdomain.NewOrderCreated(orderdomain.OrderID("order-1"), orderdomain.CustomerID("customer-1"), 100).
		AppendMetadata("internalized", "true").(orderdomain.OrderCreated)
	paid := orderdomain.NewOrderPaid(orderdomain.OrderID("order-1"), orderdomain.CustomerID("customer-1"))
	cancelled := orderdomain.NewOrderCancelled(orderdomain.OrderID("order-2"), orderdomain.CustomerID("customer-2"))
	events := []orderdomain.OrderEvent{created, paid, cancelled}

	registry, err := schemaVersionRegistry(OrderEventStreamSchema, serialization.BackwardTransitive)
	if err != nil {
		t.Fatalf("OrderEventStreamSchema: %v", err)
	}
	schema, err := registry.CurrentSchema()
	if err != nil {
		t.Fatalf("CurrentSchema: %v", err)
	}

	conv := newEventStreamConverter(registry)
	projected := conv.ToSchema(events)

	wire, err := avro.Marshal(schema, projected)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	var decoded []any
	if err := avro.Unmarshal(schema, wire, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	got := conv.FromSchema(decoded)
	if len(got) != 3 {
		t.Fatalf("len = %d, want 3", len(got))
	}
	c, ok := got[0].(orderdomain.OrderCreated)
	if !ok {
		t.Fatalf("got[0] type = %T, want OrderCreated", got[0])
	}
	if c.OrderID.String() != "order-1" || c.CustomerID.String() != "customer-1" || c.Amount != 100 || c.EventID() != created.EventID() {
		t.Fatalf("got[0] = %+v, want order-1/customer-1/100/%v", c, created.EventID())
	}
	if c.Metadata()["internalized"] != "true" {
		t.Fatalf("got[0].metadata = %v, want internalized=true", c.Metadata())
	}
	p, ok := got[1].(orderdomain.OrderPaid)
	if !ok {
		t.Fatalf("got[1] type = %T, want OrderPaid", got[1])
	}
	if p.OrderID.String() != "order-1" || p.CustomerID.String() != "customer-1" || p.EventID() != paid.EventID() {
		t.Fatalf("got[1] = %+v, want order-1/customer-1/%v", p, paid.EventID())
	}
	x, ok := got[2].(orderdomain.OrderCancelled)
	if !ok {
		t.Fatalf("got[2] type = %T, want OrderCancelled", got[2])
	}
	if x.OrderID.String() != "order-2" || x.CustomerID.String() != "customer-2" || x.EventID() != cancelled.EventID() {
		t.Fatalf("got[2] = %+v, want order-2/customer-2/%v", x, cancelled.EventID())
	}
}
