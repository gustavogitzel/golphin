// Package dynamo provides a DynamoDB-backed SchemaRepository.
// The target table uses a composite key: partition key "id" (string, the schema
// id) and sort key "version" (string, the schema version). Each schema version
// is one item carrying the attributes id (S), version (S) and definition (S).
package dynamo

import (
	"context"
	"errors"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/gustavogitzel/golphin/serialization"
	"github.com/gustavogitzel/golphin/serialization/schemastore"
)

// DynamoDB attribute names. "definition" is not a DynamoDB reserved word, but
// every attribute is referenced through an expression attribute name for
// consistency.
const (
	attrID         = "id"
	attrVersion    = "version"
	attrDefinition = "definition"
)

// Repository is a DynamoDB-backed SchemaRepository.
type Repository struct {
	client    DynamoAPI
	tableName string
}

// NewRepository builds a DynamoDB schema repository for the given table. The
// table name is a trusted identifier set at configuration time.
func NewRepository(client DynamoAPI, tableName string) *Repository {
	return &Repository{client: client, tableName: tableName}
}

// ValidateSchema is a no-op: DynamoDB tables are provisioned out-of-band (e.g.
// by Terraform/CloudFormation), so there is no migration to run at startup.
func (r *Repository) ValidateSchema(context.Context) error {
	return nil
}

// ListVersions returns all registered versions of a schema id.
func (r *Repository) ListVersions(ctx context.Context, id schemastore.SchemaID) (map[serialization.SchemaVersion]serialization.SchemaDefinition, error) {
	input := &dynamodb.QueryInput{
		TableName:                 aws.String(r.tableName),
		KeyConditionExpression:    aws.String("#id = :id"),
		ExpressionAttributeNames:  map[string]string{"#id": attrID},
		ExpressionAttributeValues: map[string]types.AttributeValue{":id": stringValue(id.String())},
	}
	items, err := queryAll(ctx, r.client, input)
	if err != nil {
		return nil, err
	}
	out := make(map[serialization.SchemaVersion]serialization.SchemaDefinition, len(items))
	for _, item := range items {
		version, err := stringAttr(item, attrVersion)
		if err != nil {
			return nil, err
		}
		definition, err := stringAttr(item, attrDefinition)
		if err != nil {
			return nil, err
		}
		out[serialization.SchemaVersion(version)] = serialization.SchemaDefinition(definition)
	}
	return out, nil
}

// Save registers a schema definition under id+version. A concurrent write of
// the same id+version surfaces as a SchemaConcurrencyError carrying the
// already-registered definition.
func (r *Repository) Save(ctx context.Context, id schemastore.SchemaID, version serialization.SchemaVersion, definition serialization.SchemaDefinition) error {
	_, err := r.client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName:                aws.String(r.tableName),
		Item:                     itemFor(id, version, definition),
		ConditionExpression:      aws.String("attribute_not_exists(#version)"),
		ExpressionAttributeNames: map[string]string{"#version": attrVersion},
	})
	if err != nil {
		var ccfe *types.ConditionalCheckFailedException
		if errors.As(err, &ccfe) {
			registered, getErr := r.Get(ctx, id, version)
			if getErr != nil {
				return getErr
			}
			return schemastore.SchemaConcurrencyError{
				ID:                         id,
				Version:                    version,
				RegisteredSchemaDefinition: registered,
			}
		}
		return err
	}
	return nil
}

// Get returns the schema definition for id+version. A missing schema is
// represented by an empty definition and a nil error.
func (r *Repository) Get(ctx context.Context, id schemastore.SchemaID, version serialization.SchemaVersion) (serialization.SchemaDefinition, error) {
	out, err := r.client.GetItem(ctx, &dynamodb.GetItemInput{
		TableName: aws.String(r.tableName),
		Key: map[string]types.AttributeValue{
			attrID:      stringValue(id.String()),
			attrVersion: stringValue(string(version)),
		},
	})
	if err != nil {
		return "", err
	}
	if len(out.Item) == 0 {
		return "", nil
	}
	definition, err := stringAttr(out.Item, attrDefinition)
	if err != nil {
		return "", err
	}
	return serialization.SchemaDefinition(definition), nil
}

// queryAll drains a Query result, following LastEvaluatedKey pagination.
func queryAll(ctx context.Context, client DynamoAPI, input *dynamodb.QueryInput) ([]map[string]types.AttributeValue, error) {
	var items []map[string]types.AttributeValue
	for {
		out, err := client.Query(ctx, input)
		if err != nil {
			return nil, err
		}
		items = append(items, out.Items...)
		if len(out.LastEvaluatedKey) == 0 {
			return items, nil
		}
		input.ExclusiveStartKey = out.LastEvaluatedKey
	}
}

// itemFor serializes a schema into a DynamoDB item.
func itemFor(id schemastore.SchemaID, version serialization.SchemaVersion, definition serialization.SchemaDefinition) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{
		attrID:         stringValue(id.String()),
		attrVersion:    stringValue(string(version)),
		attrDefinition: stringValue(string(definition)),
	}
}

func stringValue(v string) types.AttributeValue {
	return &types.AttributeValueMemberS{Value: v}
}

func stringAttr(item map[string]types.AttributeValue, name string) (string, error) {
	av, ok := item[name]
	if !ok {
		return "", fmt.Errorf("missing attribute %q", name)
	}
	s, ok := av.(*types.AttributeValueMemberS)
	if !ok {
		return "", fmt.Errorf("attribute %q is not a string", name)
	}
	return s.Value, nil
}

// Compile-time interface compliance.
var _ schemastore.SchemaRepository = (*Repository)(nil)
