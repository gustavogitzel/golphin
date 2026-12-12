package schemaregistry

import (
	"fmt"

	"github.com/gustavogitzel/golphin/messaging"
	"github.com/gustavogitzel/golphin/serialization"
)

// SubjectNameStrategy determines how a schema subject is derived from an
// endpoint and a schema type.
type SubjectNameStrategy int

const (
	// subjectNameStrategyUnknown is the zero value, used to detect an
	// unconfigured strategy.
	subjectNameStrategyUnknown SubjectNameStrategy = iota

	// EndpointNameStrategy names the subject after the endpoint
	// ("<endpoint>-value").
	EndpointNameStrategy

	// SchemaNameStrategy names the subject after the schema type.
	SchemaNameStrategy

	// EndpointSchemaNameStrategy names the subject "<endpoint>-<schemaType>".
	EndpointSchemaNameStrategy
)

// SubjectName derives the subject name for the given endpoint and schema type.
func (s SubjectNameStrategy) SubjectName(endpoint messaging.Endpoint, schemaType serialization.SchemaType) string {
	switch s {
	case EndpointNameStrategy:
		return string(endpoint) + "-value"
	case SchemaNameStrategy:
		return string(schemaType)
	case EndpointSchemaNameStrategy:
		return string(endpoint) + "-" + string(schemaType)
	default:
		return ""
	}
}

// String returns the strategy name.
func (s SubjectNameStrategy) String() string {
	switch s {
	case EndpointNameStrategy:
		return "ENDPOINT_NAME"
	case SchemaNameStrategy:
		return "SCHEMA_NAME"
	case EndpointSchemaNameStrategy:
		return "ENDPOINT_SCHEMA_NAME"
	default:
		return "UNKNOWN"
	}
}

// ParseSubjectNameStrategy maps a SubjectNameStrategy enum name to a
// SubjectNameStrategy. An empty string yields subjectNameStrategyUnknown (the
// unset value); an unknown name returns an error.
func ParseSubjectNameStrategy(s string) (SubjectNameStrategy, error) {
	switch s {
	case "":
		return subjectNameStrategyUnknown, nil
	case "ENDPOINT_NAME":
		return EndpointNameStrategy, nil
	case "SCHEMA_NAME":
		return SchemaNameStrategy, nil
	case "ENDPOINT_SCHEMA_NAME":
		return EndpointSchemaNameStrategy, nil
	default:
		return subjectNameStrategyUnknown, fmt.Errorf("unknown subject name strategy %q", s)
	}
}
