package avro

// Converter converts a domain value S to/from an Avro-representable value A
// (a struct with avro tags), carrying the versioned schema.
// S is the domain type (event, command, snapshot root, ...) and A is the value
// actually handed to the Avro encoder (often the same type when the domain
// already carries avro tags, or a projected DTO when it does not).
type Converter[S any, A any] interface {
	// ToSchema projects the domain value into its Avro representation.
	ToSchema(S) A
	// FromSchema restores the domain value from its Avro representation.
	FromSchema(A) S
	// Schema returns the versioned schema of A.
	Schema() *SchemaVersionRegistry
}

// converterFunc is a functional Converter.
type converterFunc[S any, A any] struct {
	toSchema   func(S) A
	fromSchema func(A) S
	schema     *SchemaVersionRegistry
}

func (c converterFunc[S, A]) ToSchema(s S) A                 { return c.toSchema(s) }
func (c converterFunc[S, A]) FromSchema(a A) S               { return c.fromSchema(a) }
func (c converterFunc[S, A]) Schema() *SchemaVersionRegistry { return c.schema }

// NewConverter builds a Converter from the projection functions and the
// versioned schema.
func NewConverter[S any, A any](toSchema func(S) A, fromSchema func(A) S, schema *SchemaVersionRegistry) Converter[S, A] {
	return converterFunc[S, A]{toSchema: toSchema, fromSchema: fromSchema, schema: schema}
}

// NewIdentityConverter builds a Converter for the case S == A: the domain value
// already carries the avro tags and no projection is needed.
func NewIdentityConverter[S any](schema *SchemaVersionRegistry) Converter[S, S] {
	return converterFunc[S, S]{
		toSchema:   func(s S) S { return s },
		fromSchema: func(s S) S { return s },
		schema:     schema,
	}
}

// compile-time compliance
var (
	_ Converter[any, any] = converterFunc[any, any]{}
)
