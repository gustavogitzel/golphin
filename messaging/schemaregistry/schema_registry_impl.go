package schemaregistry

import (
	"context"

	cschemaregistry "github.com/confluentinc/confluent-kafka-go/v2/schemaregistry"

	"github.com/gustavogitzel/golphin/logging"
	"github.com/gustavogitzel/golphin/messaging"
	"github.com/gustavogitzel/golphin/serialization"
)

// schemaRegistryClient is the subset of the Confluent Client used by the
// implementation. The real *schemaregistry.Client satisfies it structurally,
// and it keeps the implementation testable with a minimal fake.
type schemaRegistryClient interface {
	Register(subject string, schema cschemaregistry.SchemaInfo, normalize bool) (int, error)
	GetID(subject string, schema cschemaregistry.SchemaInfo, normalize bool) (int, error)
	GetBySubjectAndID(subject string, id int) (cschemaregistry.SchemaInfo, error)
	GetSubjectsAndVersionsByID(id int) ([]cschemaregistry.SubjectAndVersion, error)
	UpdateCompatibility(subject string, update cschemaregistry.Compatibility) (cschemaregistry.Compatibility, error)
	GetDefaultCompatibility() (cschemaregistry.Compatibility, error)
	Close() error
}

type schemaRegistry struct {
	client              schemaRegistryClient
	autoRegisterSchemas bool
	normalizeSchemas    bool
	subjectNameStrategy SubjectNameStrategy
	logger              logging.Logger
}

func (i *schemaRegistry) checkConnection() error {
	if _, err := i.client.GetDefaultCompatibility(); err != nil {
		return ConnectionError{Cause: err}
	}
	return nil
}

func (i *schemaRegistry) GetSchemaID(
	ctx context.Context,
	endpoint messaging.Endpoint,
	definition serialization.SchemaDefinition,
	provider SchemaProvider,
	mode serialization.SchemaCompatibilityMode,
) (int, error) {
	_ = ctx
	parsed, err := provider.Parse(definition)
	if err != nil {
		return 0, err
	}
	subject := i.subjectNameStrategy.SubjectName(endpoint, parsed.SchemaType())

	if mode != "" {
		i.updateCompatibility(subject, mode)
	}

	info := cschemaregistry.SchemaInfo{Schema: string(definition), SchemaType: provider.TypeName()}
	if i.autoRegisterSchemas {
		i.logger.InfoContext(ctx, "registering schema", "subject", subject)
		return i.client.Register(subject, info, i.normalizeSchemas)
	}
	i.logger.InfoContext(ctx, "getting schema", "subject", subject)
	return i.client.GetID(subject, info, i.normalizeSchemas)
}

func (i *schemaRegistry) GetParsedSchema(
	ctx context.Context,
	endpoint messaging.Endpoint,
	schemaID int,
) (ParsedSchema, error) {
	_ = ctx
	// The Confluent Go client resolves schemas by (subject, id) and exposes no
	// get-by-global-id. Read the schema content through any of the subjects
	// registered for this id, derive the endpoint subject from the schema type,
	// then fetch the canonical schema under that subject .
	subjectsAndVersions, err := i.client.GetSubjectsAndVersionsByID(schemaID)
	if err != nil {
		return ParsedSchema{}, err
	}
	if len(subjectsAndVersions) == 0 {
		return ParsedSchema{}, SchemaNotFoundError{SchemaID: schemaID}
	}
	info, err := i.client.GetBySubjectAndID(subjectsAndVersions[0].Subject, schemaID)
	if err != nil {
		return ParsedSchema{}, err
	}
	parsed, err := parseSchemaInfo(info)
	if err != nil {
		return ParsedSchema{}, err
	}
	subject := i.subjectNameStrategy.SubjectName(endpoint, parsed.SchemaType())

	i.logger.InfoContext(ctx, "getting schema", "subject", subject)
	info, err = i.client.GetBySubjectAndID(subject, schemaID)
	if err != nil {
		return ParsedSchema{}, SchemaNotFoundError{Subject: subject, SchemaID: schemaID}
	}
	return parseSchemaInfo(info)
}

func (i *schemaRegistry) updateCompatibility(subject string, mode serialization.SchemaCompatibilityMode) {
	c, err := compatibility(mode)
	if err != nil {
		i.logger.Error("failed to update compatibility mode", "subject", subject, "mode", mode, "error", err)
		return
	}
	if _, err := i.client.UpdateCompatibility(subject, c); err != nil {
		i.logger.Error("failed to update compatibility mode", "subject", subject, "mode", mode, "error", err)
	}
}

func (i *schemaRegistry) Close() error {
	return i.client.Close()
}

// parseSchemaInfo converts a Confluent SchemaInfo into a ParsedSchema. Non-AVRO
// schemas are returned with only their type name so the subscriber decorator
// can reject them with a clear error.
func parseSchemaInfo(info cschemaregistry.SchemaInfo) (ParsedSchema, error) {
	if info.SchemaType != avroTypeName {
		return ParsedSchema{typeName: info.SchemaType}, nil
	}
	return parseAvro(serialization.SchemaDefinition(info.Schema))
}

// compatibility maps a golphin serialization compatibility mode to the
// Confluent enum.
func compatibility(mode serialization.SchemaCompatibilityMode) (cschemaregistry.Compatibility, error) {
	switch mode {
	case serialization.BackwardTransitive:
		return cschemaregistry.BackwardTransitive, nil
	case serialization.ForwardTransitive:
		return cschemaregistry.ForwardTransitive, nil
	case serialization.FullTransitive:
		return cschemaregistry.FullTransitive, nil
	default:
		return 0, UnsupportedCompatibilityModeError{Mode: string(mode)}
	}
}
