package protobuf

import (
	"fmt"
	"reflect"

	"google.golang.org/protobuf/proto"

	"github.com/gustavogitzel/golphin/serialization"
)

// Converter converts a domain value S to/from a protobuf message M. M must be a
// pointer to a generated message struct (e.g. *PayOrderCommand) so the message
// is never copied by value (generated messages embed a mutex).
type Converter[S any, M any] interface {
	ToProto(S) M
	FromProto(M) S
}

// converterFunc is a functional Converter.
type converterFunc[S any, M any] struct {
	toProto   func(S) M
	fromProto func(M) S
}

func (c converterFunc[S, M]) ToProto(s S) M   { return c.toProto(s) }
func (c converterFunc[S, M]) FromProto(m M) S { return c.fromProto(m) }

// NewConverter builds a Converter from projection functions. M must be a
// pointer to a generated protobuf message struct.
func NewConverter[S any, M any](toProto func(S) M, fromProto func(M) S) Converter[S, M] {
	return converterFunc[S, M]{toProto: toProto, fromProto: fromProto}
}

// erasedConverter is the type-erased form of Converter[S, M].
type erasedConverter interface {
	sourceType() reflect.Type
	schemaType() serialization.SchemaType
	toProto(v any) (proto.Message, error)
	// deserialize unmarshals data into M, converts it to S and assigns it to
	// target (which must be *S).
	deserialize(data []byte, target any) error
	// deserializeValue unmarshals data into M, converts it to S and returns the
	// domain value as any. Used by polymorphic deserialization, where the
	// concrete type is resolved from the schema type (not the target).
	deserializeValue(data []byte) (any, error)
}

type converterAdapter[S any, M any] struct {
	converter Converter[S, M]
	srcType   reflect.Type
	name      serialization.SchemaType
}

func (e *converterAdapter[S, M]) sourceType() reflect.Type { return e.srcType }

func (e *converterAdapter[S, M]) schemaType() serialization.SchemaType { return e.name }

func (e *converterAdapter[S, M]) toProto(v any) (proto.Message, error) {
	s, ok := v.(S)
	if !ok {
		return nil, fmt.Errorf("protobuf converter: got %T, want %T", v, *new(S))
	}
	m := e.converter.ToProto(s)
	msg, ok := any(m).(proto.Message)
	if !ok {
		return nil, fmt.Errorf("protobuf converter: %T does not implement proto.Message", m)
	}
	return msg, nil
}

func (e *converterAdapter[S, M]) deserialize(data []byte, target any) error {
	ptr, ok := target.(*S)
	if !ok {
		return fmt.Errorf("protobuf converter: target is %T, want %T", target, *new(S))
	}
	m, err := e.unmarshal(data)
	if err != nil {
		return err
	}
	*ptr = e.converter.FromProto(m)
	return nil
}

func (e *converterAdapter[S, M]) deserializeValue(data []byte) (any, error) {
	m, err := e.unmarshal(data)
	if err != nil {
		return nil, err
	}
	return e.converter.FromProto(m), nil
}

func (e *converterAdapter[S, M]) unmarshal(data []byte) (M, error) {
	m, err := newMessage[M]()
	if err != nil {
		return m, err
	}
	if err := proto.Unmarshal(data, any(m).(proto.Message)); err != nil {
		return m, serialization.DeserializerError{ID: fmt.Sprintf("%T", *new(S)), Cause: err}
	}
	return m, nil
}

// newMessage allocates a fresh message of type M. M must be a pointer to a
// generated protobuf message struct (e.g. *PayOrderCommand).
func newMessage[M any]() (M, error) {
	var zero M
	t := reflect.TypeOf(zero)
	if t == nil || t.Kind() != reflect.Ptr {
		return zero, fmt.Errorf("protobuf converter: M must be a pointer message, got %T", zero)
	}
	msg := reflect.New(t.Elem())
	if _, ok := msg.Interface().(proto.Message); !ok {
		return zero, fmt.Errorf("protobuf converter: %T does not implement proto.Message", zero)
	}
	return msg.Interface().(M), nil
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
func (r *ConverterRegistry) Register[S any, M any](c Converter[S, M]) error {
	return r.register("", c)
}

// RegisterTyped registers a converter indexed by the domain type S and by the
// given logical schema type name. The name is what a serialized message carries
// in its schema-type header so the deserializer can resolve the concrete type
// when the target is an interface.
func (r *ConverterRegistry) RegisterTyped[S any, M any](name serialization.SchemaType, c Converter[S, M]) error {
	return r.register(name, c)
}

func (r *ConverterRegistry) register[S any, M any](name serialization.SchemaType, c Converter[S, M]) error {
	var zeroS S
	srcType := reflect.TypeOf(zeroS)
	if _, ok := r.bySourceType[srcType]; ok {
		return fmt.Errorf("protobuf converter already registered for source type %v", srcType)
	}
	impl := &converterAdapter[S, M]{converter: c, srcType: srcType, name: name}
	r.bySourceType[srcType] = impl
	if name != "" {
		if _, ok := r.bySchemaType[name]; ok {
			return fmt.Errorf("protobuf converter already registered for schema type %q", name)
		}
		r.bySchemaType[name] = impl
	}
	return nil
}

// findSerializerConverter resolves a converter by the domain value's type.
func (r *ConverterRegistry) findSerializerConverter(v any) (erasedConverter, error) {
	c, ok := r.bySourceType[reflect.TypeOf(v)]
	if !ok {
		return nil, fmt.Errorf("protobuf converter not found for source type %T", v)
	}
	return c, nil
}

// findDeserializerConverter resolves a converter by the target's element type
// (target is *S).
func (r *ConverterRegistry) findDeserializerConverter(target any) (erasedConverter, error) {
	t := reflect.TypeOf(target)
	if t == nil || t.Kind() != reflect.Ptr {
		return nil, fmt.Errorf("protobuf converter: target must be a pointer, got %T", target)
	}
	c, ok := r.bySourceType[t.Elem()]
	if !ok {
		return nil, fmt.Errorf("protobuf converter not found for target type %v", t.Elem())
	}
	return c, nil
}

// findDeserializerConverterBySchemaType resolves a converter by its logical
// schema type name, used for polymorphic deserialization into an interface
// target.
func (r *ConverterRegistry) findDeserializerConverterBySchemaType(schemaType serialization.SchemaType) (erasedConverter, error) {
	c, ok := r.bySchemaType[schemaType]
	if !ok {
		return nil, fmt.Errorf("protobuf converter not found for schema type %q", schemaType)
	}
	return c, nil
}

var (
	_ Converter[any, any] = converterFunc[any, any]{}
)
