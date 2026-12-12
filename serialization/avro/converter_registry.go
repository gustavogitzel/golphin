package avro

import (
	"fmt"
	"reflect"

	"github.com/gustavogitzel/golphin/serialization"
	"github.com/hamba/avro/v2"
)

// erasedConverter is the type-erased form of Converter[S, A]. It lets the
// registry hold converters of any concrete types while exposing the operations
// through `any`.
type erasedConverter interface {
	schema() *SchemaVersionRegistry
	sourceType() reflect.Type
	toSchema(v any) (any, error)
	// deserialize decodes data into A using the writer schema, converts it to S
	// and assigns it to target (which must be *S).
	deserialize(decoder Decoder, writerSchema avro.Schema, data []byte, target any) error
	// deserializeValue decodes data into A and returns the domain value S as any.
	// Used by polymorphic deserialization, where the concrete type is resolved
	// from the schema (not the target).
	deserializeValue(decoder Decoder, writerSchema avro.Schema, data []byte) (any, error)
}

// converterAdapter adapts a Converter[S, A] to the erased form.
type converterAdapter[S any, A any] struct {
	converter Converter[S, A]
	srcType   reflect.Type
}

func (e *converterAdapter[S, A]) schema() *SchemaVersionRegistry { return e.converter.Schema() }
func (e *converterAdapter[S, A]) sourceType() reflect.Type       { return e.srcType }

func (e *converterAdapter[S, A]) toSchema(v any) (any, error) {
	s, ok := v.(S)
	if !ok {
		return nil, fmt.Errorf("avro converter: got %T, want %T", v, *new(S))
	}
	return e.converter.ToSchema(s), nil
}

func (e *converterAdapter[S, A]) deserialize(decoder Decoder, writerSchema avro.Schema, data []byte, target any) error {
	ptr, ok := target.(*S)
	if !ok {
		return fmt.Errorf("avro converter: target is %T, want %T", target, *new(S))
	}
	var a A
	if err := decoder.Unmarshal(writerSchema, data, &a); err != nil {
		return err
	}
	*ptr = e.converter.FromSchema(a)
	return nil
}

func (e *converterAdapter[S, A]) deserializeValue(decoder Decoder, writerSchema avro.Schema, data []byte) (any, error) {
	var a A
	if err := decoder.Unmarshal(writerSchema, data, &a); err != nil {
		return nil, err
	}
	return e.converter.FromSchema(a), nil
}

// ConverterRegistry resolves converters by domain type (and, for polymorphic
// deserialization, by Avro schema type).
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

// Register registers a converter, indexing it by the domain type S and by the
// Avro schema type (full name). Duplicate source types are rejected.
func (r *ConverterRegistry) Register[S any, A any](c Converter[S, A]) error {
	var zeroS S
	srcType := reflect.TypeOf(zeroS)

	if _, ok := r.bySourceType[srcType]; ok {
		return fmt.Errorf("avro converter already registered for source type %v", srcType)
	}
	impl := &converterAdapter[S, A]{converter: c, srcType: srcType}
	r.bySourceType[srcType] = impl

	if current, err := c.Schema().CurrentSchema(); err == nil {
		schemaType := schemaTypeOf(current)
		if _, ok := r.bySchemaType[schemaType]; ok {
			return fmt.Errorf("avro converter already registered for schema type %q", schemaType)
		}
		r.bySchemaType[schemaType] = impl
	}
	return nil
}

// findSerializerConverter resolves a converter by the domain value's type.
func (r *ConverterRegistry) findSerializerConverter(v any) (erasedConverter, error) {
	c, ok := r.bySourceType[reflect.TypeOf(v)]
	if !ok {
		return nil, fmt.Errorf("avro converter not found for source type %T", v)
	}
	return c, nil
}

// findDeserializerConverter resolves a converter by the target's element type
// (target is *S).
func (r *ConverterRegistry) findDeserializerConverter(target any) (erasedConverter, error) {
	t := reflect.TypeOf(target)
	if t == nil || t.Kind() != reflect.Ptr {
		return nil, fmt.Errorf("avro converter: target must be a pointer, got %T", target)
	}
	c, ok := r.bySourceType[t.Elem()]
	if !ok {
		return nil, fmt.Errorf("avro converter not found for target type %v", t.Elem())
	}
	return c, nil
}

// findDeserializerConverterBySchemaType resolves a converter by the Avro schema
// type (full name), used for polymorphic deserialization into an interface
// target.
func (r *ConverterRegistry) findDeserializerConverterBySchemaType(schemaType serialization.SchemaType) (erasedConverter, error) {
	c, ok := r.bySchemaType[schemaType]
	if !ok {
		return nil, fmt.Errorf("avro converter not found for schema type %q", schemaType)
	}
	return c, nil
}
