package order

import "testing"

func TestAppendMetadataIsImmutable(t *testing.T) {
	created := NewOrderCreated(OrderID("order-1"), CustomerID("customer-1"), 100)

	tagged := created.AppendMetadata("internalized", "true")

	// The original event is untouched.
	if len(created.Metadata()) != 0 {
		t.Fatalf("original metadata = %v, want empty", created.Metadata())
	}

	// The tagged copy carries the new metadata and keeps the event identity.
	got, ok := tagged.(OrderCreated)
	if !ok {
		t.Fatalf("tagged type = %T, want OrderCreated", tagged)
	}
	if got.Metadata()["internalized"] != "true" {
		t.Fatalf("tagged metadata[internalized] = %q, want true", got.Metadata()["internalized"])
	}
	if got.OrderID.String() != "order-1" || got.CustomerID.String() != "customer-1" {
		t.Fatalf("tagged event identity changed: %+v", got)
	}
}

func TestAppendMetadataChains(t *testing.T) {
	paid := NewOrderPaid(OrderID("order-1"), CustomerID("customer-1"))

	tagged := paid.AppendMetadata("internalized", "true").AppendMetadata("retry", "1")

	m := tagged.Metadata()
	if m["internalized"] != "true" || m["retry"] != "1" {
		t.Fatalf("chained metadata = %v, want internalized=true + retry=1", m)
	}
	if len(paid.Metadata()) != 0 {
		t.Fatalf("original metadata = %v, want empty", paid.Metadata())
	}
}
