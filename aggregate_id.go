package golphin

// AggregateID identifies an aggregate.
// String() is the canonical id value, used to build the aggregate key
// ("type:id"). The aggregate type name is NOT carried here: it is declared
// once in the aggregate registry (Register(name, ...)) and propagated by the
// registry — mirroring Koffee, where AggregateId is a bare marker interface and
// the name comes from the registered metadata.
// It allows both a named string type (type OrderID string) and a UUID
// (type OrderID uuid.UUID).
type AggregateID interface {
	String() string
}
