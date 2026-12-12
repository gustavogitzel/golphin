package json

import (
	"encoding/json"
	"fmt"
	"reflect"

	"github.com/gustavogitzel/golphin/serialization"
)

// Converter converts a domain value S to/from a JSON-representable value N,
// letting the domain project itself to a DTO when needed.
// S is the domain type and N is the value handed to encoding/json (often the
// same type when the domain is already JSON-serializable).
type Converter[S any, N any] interface {
	ToSchema(S) N
	FromSchema(N) S
}

// converterFunc is a functional Converter.
type converterFunc[S any, N any] struct {
	toSchema   func(S) N
	fromSchema func(N) S
}

func (c converterFunc[S, N]) ToSchema(s S) N   { return c.toSchema(s) }
func (c converterFunc[S, N]) FromSchema(n N) S { return c.fromSchema(n) }

// NewConverter builds a Converter from projection functions.
func NewConverter[S any, N any](toSchema func(S) N, fromSchema func(N) S) Converter[S, N] {
	return converterFunc[S, N]{toSchema: toSchema, fromSchema: fromSchema}
}

// NewIdentityConverter builds a Converter for the case S == N.
func NewIdentityConverter[S any]() Converter[S, S] {
	return converterFunc[S, S]{
		toSchema:   func(s S) S { return s },
		fromSchema: func(s S) S { return s },
	}
}

// erasedConverter is the type-erased form of Converter[S, N].
type erasedConverter interface {
	sourceType() reflect.Type
	schemaType() serialization.SchemaType
	toSchema(v any) (any, error)
	// deserialize unmarshals data into N, converts it to S and assigns it to
	// target (which must be *S).
	deserialize(data []byte, target any) error
	// deserializeValue unmarshals data into N, converts it to S and returns the
	// domain value as any. Used by polymorphic deserialization, where the
	// concrete type is resolved from the schema type (not the target).
	deserializeValue(data []byte) (any, error)
}

type converterAdapter[S any, N any] struct {
	converter Converter[S, N]
	srcType   reflect.Type
	name      serialization.SchemaType
}

func (e *converterAdapter[S, N]) sourceType() reflect.Type { return e.srcType }

func (e *converterAdapter[S, N]) schemaType() serialization.SchemaType { return e.name }

func (e *converterAdapter[S, N]) toSchema(v any) (any, error) {
	s, ok := v.(S)
	if !ok {
		return nil, fmt.Errorf("jackson converter: got %T, want %T", v, *new(S))
	}
	return e.converter.ToSchema(s), nil
}

func (e *converterAdapter[S, N]) deserialize(data []byte, target any) error {
	ptr, ok := target.(*S)
	if !ok {
		return fmt.Errorf("jackson converter: target is %T, want %T", target, *new(S))
	}
	var n N
	if err := json.Unmarshal(data, &n); err != nil {
		return serialization.DeserializerError{ID: fmt.Sprintf("%T", target), Cause: err}
	}
	*ptr = e.converter.FromSchema(n)
	return nil
}

func (e *converterAdapter[S, N]) deserializeValue(data []byte) (any, error) {
	var n N
	if err := json.Unmarshal(data, &n); err != nil {
		return nil, serialization.DeserializerError{ID: fmt.Sprintf("%T", *new(S)), Cause: err}
	}
	return e.converter.FromSchema(n), nil
}

// ConverterRegistry resolves converters by domain type (and, for polymorphic
// deserialization, by a logical schema type name).
type ConverterRegistry struct {
	bySourceType map[reflect.Type]erasedConverter
	bySchemaType map[serialization.SchemaType]erasedConverter
}

// NewConverterRegistry builds an empty registry.
func NewConverterRegistry() *ConverterRegistry {
	return &ConverterRegistry{
		bySourceType: map[reflect.Type]erasedConverter{},
		bySchemaType: map[serialization.SchemaType]erasedConverter{},
	}
}

// Register registers a converter, indexing it by the domain type S only.
func (r *ConverterRegistry) Register[S any, N any](c Converter[S, N]) error {
	return r.register("", c)
}

// RegisterTyped registers a converter indexed by the domain type S and by the
// given logical schema type name. The name is what a serialized message carries
// in its schema-type header so the deserializer can resolve the concrete type
// when the target is an interface.
func (r *ConverterRegistry) RegisterTyped[S any, N any](name serialization.SchemaType, c Converter[S, N]) error {
	return r.register(name, c)
}

func (r *ConverterRegistry) register[S any, N any](name serialization.SchemaType, c Converter[S, N]) error {
	var zeroS S
	srcType := reflect.TypeOf(zeroS)
	if _, ok := r.bySourceType[srcType]; ok {
		return fmt.Errorf("jackson converter already registered for source type %v", srcType)
	}
	impl := &converterAdapter[S, N]{converter: c, srcType: srcType, name: name}
	r.bySourceType[srcType] = impl
	if name != "" {
		if _, ok := r.bySchemaType[name]; ok {
			return fmt.Errorf("jackson converter already registered for schema type %q", name)
		}
		r.bySchemaType[name] = impl
	}
	return nil
}

// findSerializerConverter resolves a converter by the domain value's type.
func (r *ConverterRegistry) findSerializerConverter(v any) (erasedConverter, error) {
	c, ok := r.bySourceType[reflect.TypeOf(v)]
	if !ok {
		return nil, fmt.Errorf("jackson converter not found for source type %T", v)
	}
	return c, nil
}

// findDeserializerConverter resolves a converter by the target's element type
// (target is *S).
func (r *ConverterRegistry) findDeserializerConverter(target any) (erasedConverter, error) {
	t := reflect.TypeOf(target)
	if t == nil || t.Kind() != reflect.Ptr {
		return nil, fmt.Errorf("jackson converter: target must be a pointer, got %T", target)
	}
	c, ok := r.bySourceType[t.Elem()]
	if !ok {
		return nil, fmt.Errorf("jackson converter not found for target type %v", t.Elem())
	}
	return c, nil
}

// findDeserializerConverterBySchemaType resolves a converter by its logical
// schema type name, used for polymorphic deserialization into an interface
// target.
func (r *ConverterRegistry) findDeserializerConverterBySchemaType(schemaType serialization.SchemaType) (erasedConverter, error) {
	c, ok := r.bySchemaType[schemaType]
	if !ok {
		return nil, fmt.Errorf("jackson converter not found for schema type %q", schemaType)
	}
	return c, nil
}

var (
	_ Converter[any, any] = converterFunc[any, any]{}
)
