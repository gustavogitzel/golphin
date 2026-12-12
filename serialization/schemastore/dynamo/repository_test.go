package dynamo

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/gustavogitzel/golphin/serialization"
	"github.com/gustavogitzel/golphin/serialization/schemastore"
)

const tableName = "test-schemas"

func testSchemaID() schemastore.SchemaID {
	return schemastore.SchemaID{
		Encoding:   serialization.JSON,
		Provider:   serialization.JACKSON,
		SchemaType: "test",
	}
}

// fakeDynamo is an in-memory DynamoAPI.
type fakeDynamo struct {
	items   map[string]map[string]types.AttributeValue
	lastPut *dynamodb.PutItemInput
}

func newFakeDynamo() *fakeDynamo {
	return &fakeDynamo{items: map[string]map[string]types.AttributeValue{}}
}

func (f *fakeDynamo) itemKey(item map[string]types.AttributeValue) string {
	id := item[attrID].(*types.AttributeValueMemberS).Value
	v := item[attrVersion].(*types.AttributeValueMemberS).Value
	return id + "\x00" + v
}

func clone(item map[string]types.AttributeValue) map[string]types.AttributeValue {
	out := make(map[string]types.AttributeValue, len(item))
	for k, v := range item {
		out[k] = v
	}
	return out
}

func (f *fakeDynamo) PutItem(_ context.Context, params *dynamodb.PutItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error) {
	f.lastPut = params
	key := f.itemKey(params.Item)
	if strings.Contains(aws.ToString(params.ConditionExpression), "attribute_not_exists") {
		if _, exists := f.items[key]; exists {
			return nil, &types.ConditionalCheckFailedException{Message: aws.String("The conditional request failed")}
		}
	}
	f.items[key] = clone(params.Item)
	return &dynamodb.PutItemOutput{}, nil
}

func (f *fakeDynamo) GetItem(_ context.Context, params *dynamodb.GetItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	key := f.itemKey(params.Key)
	if item, ok := f.items[key]; ok {
		return &dynamodb.GetItemOutput{Item: clone(item)}, nil
	}
	return &dynamodb.GetItemOutput{}, nil
}

func (f *fakeDynamo) Query(_ context.Context, params *dynamodb.QueryInput, _ ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error) {
	id := params.ExpressionAttributeValues[":id"].(*types.AttributeValueMemberS).Value
	var items []map[string]types.AttributeValue
	for _, item := range f.items {
		if item[attrID].(*types.AttributeValueMemberS).Value == id {
			items = append(items, item)
		}
	}
	return &dynamodb.QueryOutput{Items: items}, nil
}

func TestSaveAndGet(t *testing.T) {
	repo := NewRepository(newFakeDynamo(), tableName)
	ctx := context.Background()
	id := testSchemaID()

	if err := repo.Save(ctx, id, "1", `{"type":"record"}`); err != nil {
		t.Fatalf("Save() error = %v", err)
	}

	got, err := repo.Get(ctx, id, "1")
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if got != `{"type":"record"}` {
		t.Fatalf("Get() = %q, want %q", got, `{"type":"record"}`)
	}

	missing, err := repo.Get(ctx, id, "2")
	if err != nil {
		t.Fatalf("Get(missing) error = %v", err)
	}
	if missing != "" {
		t.Fatalf("Get(missing) = %q, want empty", missing)
	}
}

func TestListVersions(t *testing.T) {
	repo := NewRepository(newFakeDynamo(), tableName)
	ctx := context.Background()
	id := testSchemaID()

	for _, v := range []string{"1", "2", "3"} {
		if err := repo.Save(ctx, id, serialization.SchemaVersion(v), serialization.SchemaDefinition("def-"+v)); err != nil {
			t.Fatalf("Save(%s) error = %v", v, err)
		}
	}

	got, err := repo.ListVersions(ctx, id)
	if err != nil {
		t.Fatalf("ListVersions() error = %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("ListVersions() = %d versions, want 3", len(got))
	}
	for _, v := range []string{"1", "2", "3"} {
		if got[serialization.SchemaVersion(v)] != serialization.SchemaDefinition("def-"+v) {
			t.Fatalf("ListVersions()[%s] = %q, want %q", v, got[serialization.SchemaVersion(v)], "def-"+v)
		}
	}
}

func TestListVersionsEmpty(t *testing.T) {
	repo := NewRepository(newFakeDynamo(), tableName)
	got, err := repo.ListVersions(context.Background(), testSchemaID())
	if err != nil {
		t.Fatalf("ListVersions() error = %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("ListVersions() = %v, want empty", got)
	}
}

func TestSaveDuplicateReturnsConcurrencyError(t *testing.T) {
	repo := NewRepository(newFakeDynamo(), tableName)
	ctx := context.Background()
	id := testSchemaID()

	if err := repo.Save(ctx, id, "1", `{"type":"record"}`); err != nil {
		t.Fatalf("Save() error = %v", err)
	}

	err := repo.Save(ctx, id, "1", `{"type":"record"}`)
	var conc schemastore.SchemaConcurrencyError
	if !errors.As(err, &conc) {
		t.Fatalf("expected SchemaConcurrencyError, got %v", err)
	}
	if conc.ID != id {
		t.Fatalf("ID = %v, want %v", conc.ID, id)
	}
	if conc.Version != "1" {
		t.Fatalf("Version = %q, want %q", conc.Version, "1")
	}
	if conc.RegisteredSchemaDefinition != `{"type":"record"}` {
		t.Fatalf("RegisteredSchemaDefinition = %q, want %q", conc.RegisteredSchemaDefinition, `{"type":"record"}`)
	}
}

func TestSaveUsesConditionalExpression(t *testing.T) {
	f := newFakeDynamo()
	repo := NewRepository(f, tableName)
	if err := repo.Save(context.Background(), testSchemaID(), "1", "def"); err != nil {
		t.Fatalf("Save() error = %v", err)
	}
	if f.lastPut == nil {
		t.Fatal("PutItem not called")
	}
	if aws.ToString(f.lastPut.ConditionExpression) != "attribute_not_exists(#version)" {
		t.Fatalf("ConditionExpression = %q, want attribute_not_exists(#version)", aws.ToString(f.lastPut.ConditionExpression))
	}
}

func TestValidateSchema(t *testing.T) {
	repo := NewRepository(newFakeDynamo(), tableName)
	if err := repo.ValidateSchema(context.Background()); err != nil {
		t.Fatalf("ValidateSchema() error = %v", err)
	}
}
