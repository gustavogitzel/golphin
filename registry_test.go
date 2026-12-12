package golphin

import "testing"

func TestRegistryRegisterAndFind(t *testing.T) {
	r, err := NewAggregateRegistry(
		Register[orderID]("order", func(s string) orderID { return orderID(s) }),
	)
	if err != nil {
		t.Fatalf("NewAggregateRegistry unexpected error: %v", err)
	}
	if r.Len() != 1 {
		t.Fatalf("Len() = %d, want 1", r.Len())
	}

	m, err := r.FindByName("order")
	if err != nil {
		t.Fatalf("FindByName unexpected error: %v", err)
	}
	if m.Name != "order" {
		t.Fatalf("metadata name = %q, want %q", m.Name, "order")
	}

	key, err := m.KeyOf(orderID("123"))
	if err != nil {
		t.Fatalf("KeyOf unexpected error: %v", err)
	}
	if got, want := key.String(), "order:123"; got != want {
		t.Fatalf("KeyOf = %q, want %q", got, want)
	}
}

func TestRegistryKeyOfMismatch(t *testing.T) {
	r, _ := NewAggregateRegistry(Register[orderID]("order", func(s string) orderID { return orderID(s) }))
	m, _ := r.FindByName("order")

	// testID's concrete type differs from the orderID type registered for "order".
	if _, err := m.KeyOf(testID("123")); err == nil {
		t.Fatal("KeyOf with mismatched aggregate id type must fail")
	}
}

func TestRegistryFindMissing(t *testing.T) {
	r := EmptyAggregateRegistry()
	if _, err := r.FindByName("missing"); err == nil {
		t.Fatal("FindByName of missing aggregate must fail")
	}
	if got := r.FindByNameOrNil("missing"); got != nil {
		t.Fatal("FindByNameOrNil of missing aggregate must be nil")
	}
}

func TestRegistryValidation(t *testing.T) {
	t.Run("empty", func(t *testing.T) {
		if _, err := NewAggregateRegistry(); err == nil {
			t.Fatal("NewAggregateRegistry() with no registrations must fail")
		}
	})
	t.Run("invalid name", func(t *testing.T) {
		if _, err := NewAggregateRegistry(Register[testID]("Order Bad", func(s string) testID { return testID(s) })); err == nil {
			t.Fatal("invalid name must fail")
		}
	})
	t.Run("duplicate case-insensitive", func(t *testing.T) {
		_, err := NewAggregateRegistry(
			Register[testID]("order", func(s string) testID { return testID(s) }),
			Register[orderID]("ORDER", func(s string) orderID { return orderID(s) }),
		)
		if err == nil {
			t.Fatal("duplicate name (case-insensitive) must fail")
		}
	})
}

func TestRegistryFindByNameOrNilFound(t *testing.T) {
	r, _ := NewAggregateRegistry(Register[testID]("order", func(s string) testID { return testID(s) }))
	if got := r.FindByNameOrNil("order"); got == nil {
		t.Fatal("FindByNameOrNil of registered aggregate must be non-nil")
	}
}

func TestRegistryFindByAggregateID(t *testing.T) {
	r, _ := NewAggregateRegistry(Register[orderID]("order", func(s string) orderID { return orderID(s) }))

	m, err := r.FindByAggregateID(orderID("123"))
	if err != nil {
		t.Fatalf("FindByAggregateID unexpected error: %v", err)
	}
	if m.Name != "order" {
		t.Fatalf("metadata name = %q, want %q", m.Name, "order")
	}
}
