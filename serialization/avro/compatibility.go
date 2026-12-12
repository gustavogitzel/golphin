package avro

import (
	"github.com/gustavogitzel/golphin/serialization"
	"github.com/hamba/avro/v2"
)

// CompatibilityProvider checks Avro schema compatibility across versions.
type CompatibilityProvider struct {
	encoding serialization.Encoding
}

// NewCompatibilityProvider builds a compatibility provider for the given
// encoding (typically BINARY).
func NewCompatibilityProvider(encoding serialization.Encoding) *CompatibilityProvider {
	return &CompatibilityProvider{encoding: encoding}
}

// Encoding returns the provider's encoding.
func (p *CompatibilityProvider) Encoding() serialization.Encoding { return p.encoding }

// Provider returns AVRO.
func (p *CompatibilityProvider) Provider() serialization.Provider { return serialization.AVRO }

// CheckCompatibility verifies the current schema is compatible with every
// registered version under the given mode.
func (p *CompatibilityProvider) CheckCompatibility(
	definition serialization.SchemaDefinition,
	versions map[serialization.SchemaVersion]serialization.SchemaDefinition,
	mode serialization.SchemaCompatibilityMode,
) error {
	current, err := avro.Parse(string(definition))
	if err != nil {
		return err
	}
	for version, def := range versions {
		other, err := avro.Parse(string(def))
		if err != nil {
			return err
		}
		if !compatible(current, other, mode) {
			return CompatibilityError{Version: version}
		}
	}
	return nil
}

func compatible(a, b avro.Schema, mode serialization.SchemaCompatibilityMode) bool {
	switch mode {
	case serialization.BackwardTransitive:
		return canRead(a, b)
	case serialization.ForwardTransitive:
		return canRead(b, a)
	case serialization.FullTransitive:
		return canRead(a, b) && canRead(b, a)
	default:
		return false
	}
}

// canRead reports whether the reader schema can read data written with the
// writer schema (Avro schema resolution).
func canRead(reader, writer avro.Schema) bool {
	switch r := reader.(type) {
	case *avro.RecordSchema:
		w, ok := writer.(*avro.RecordSchema)
		if !ok {
			return false
		}
		for _, rf := range r.Fields() {
			wf := findField(w, rf.Name())
			if wf == nil {
				if !rf.HasDefault() {
					return false
				}
				continue
			}
			if !canRead(rf.Type(), wf.Type()) {
				return false
			}
		}
		return true
	case *avro.PrimitiveSchema:
		w, ok := writer.(*avro.PrimitiveSchema)
		if !ok {
			return false
		}
		return r.Type() == w.Type() || promotable(w.Type(), r.Type())
	case *avro.UnionSchema:
		for _, rt := range r.Types() {
			if canRead(rt, writer) {
				return true
			}
		}
		return false
	case *avro.ArraySchema:
		w, ok := writer.(*avro.ArraySchema)
		return ok && canRead(r.Items(), w.Items())
	case *avro.MapSchema:
		w, ok := writer.(*avro.MapSchema)
		return ok && canRead(r.Values(), w.Values())
	case *avro.EnumSchema:
		w, ok := writer.(*avro.EnumSchema)
		if !ok {
			return false
		}
		return subsetOf(r.Symbols(), w.Symbols())
	case *avro.FixedSchema:
		w, ok := writer.(*avro.FixedSchema)
		return ok && r.Size() == w.Size() && r.FullName() == w.FullName()
	default:
		return false
	}
}

func findField(s *avro.RecordSchema, name string) *avro.Field {
	for _, f := range s.Fields() {
		if f.Name() == name {
			return f
		}
	}
	return nil
}

// promotable reports whether a value of writer type can be promoted to reader
// type (Avro promotion rules).
func promotable(writer, reader avro.Type) bool {
	switch writer {
	case avro.Int:
		return reader == avro.Long || reader == avro.Float || reader == avro.Double
	case avro.Long:
		return reader == avro.Float || reader == avro.Double
	case avro.Float:
		return reader == avro.Double
	case avro.String:
		return reader == avro.Bytes
	default:
		return false
	}
}

// subsetOf reports whether readerSymbols contains all writerSymbols.
func subsetOf(readerSymbols, writerSymbols []string) bool {
	readerSet := make(map[string]struct{}, len(readerSymbols))
	for _, s := range readerSymbols {
		readerSet[s] = struct{}{}
	}
	for _, s := range writerSymbols {
		if _, ok := readerSet[s]; !ok {
			return false
		}
	}
	return true
}
