package dynamo

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/eventstore"
)

const tableName = "test-events"

var testTime = time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)

func testStreamID() golphin.AggregateKey {
	return golphin.AggregateKey{AggregateType: "test", AggregateID: "agg-1"}
}

func testRaw(version int64) eventstore.RawEventStreamVersion {
	return eventstore.RawEventStreamVersion{
		StreamID:             testStreamID(),
		Version:              golphin.Version(version),
		Schema:               "avro:test:1",
		Data:                 []byte(fmt.Sprintf("data-%d", version)),
		TotalEvents:          1,
		FirstEventOccurredOn: testTime,
		LastEventOccurredOn:  testTime,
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
	var v string
	switch av := item[attrVersion].(type) {
	case *types.AttributeValueMemberN:
		v = av.Value
	case *types.AttributeValueMemberS:
		v = av.Value
	}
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
	values := params.ExpressionAttributeValues
	id := values[":id"].(*types.AttributeValueMemberS).Value

	var items []map[string]types.AttributeValue
	for _, item := range f.items {
		if item[attrID].(*types.AttributeValueMemberS).Value != id {
			continue
		}
		items = append(items, item)
	}

	expr := aws.ToString(params.KeyConditionExpression)
	itemVersion := func(item map[string]types.AttributeValue) golphin.Version {
		n, _ := strconv.ParseInt(item[attrVersion].(*types.AttributeValueMemberN).Value, 10, 64)
		return golphin.Version(n)
	}
	bound := func(av types.AttributeValue) golphin.Version {
		n, _ := strconv.ParseInt(av.(*types.AttributeValueMemberN).Value, 10, 64)
		return golphin.Version(n)
	}
	switch {
	case strings.Contains(expr, "BETWEEN"):
		lo := bound(values[":lo"])
		hi := bound(values[":hi"])
		items = keep(items, func(v golphin.Version) bool { return v >= lo && v <= hi })
	case strings.Contains(expr, ">"):
		b := bound(values[":v"])
		items = keep(items, func(v golphin.Version) bool { return v > b })
	case strings.Contains(expr, "<="):
		b := bound(values[":v"])
		items = keep(items, func(v golphin.Version) bool { return v <= b })
	}

	sort.Slice(items, func(i, j int) bool {
		if params.ScanIndexForward != nil && !*params.ScanIndexForward {
			return itemVersion(items[i]) > itemVersion(items[j])
		}
		return itemVersion(items[i]) < itemVersion(items[j])
	})

	if params.Limit != nil && len(items) > int(*params.Limit) {
		items = items[:int(*params.Limit)]
	}

	return &dynamodb.QueryOutput{Items: items}, nil
}

func keep(items []map[string]types.AttributeValue, predicate func(golphin.Version) bool) []map[string]types.AttributeValue {
	out := items[:0]
	for _, item := range items {
		n, _ := strconv.ParseInt(item[attrVersion].(*types.AttributeValueMemberN).Value, 10, 64)
		if predicate(golphin.Version(n)) {
			out = append(out, item)
		}
	}
	return out
}

func TestAppendAndReadRoundTrip(t *testing.T) {
	repo := NewRepository(newFakeDynamo(), tableName)
	ctx := context.Background()

	if err := repo.AppendToStream(ctx, testRaw(1)); err != nil {
		t.Fatalf("AppendToStream(1) error = %v", err)
	}
	if err := repo.AppendToStream(ctx, testRaw(2)); err != nil {
		t.Fatalf("AppendToStream(2) error = %v", err)
	}

	got, err := repo.ReadStream(ctx, testStreamID())
	if err != nil {
		t.Fatalf("ReadStream() error = %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("ReadStream() = %d versions, want 2", len(got))
	}
	if got[0].Version != 1 || got[1].Version != 2 {
		t.Fatalf("ReadStream() versions = %d, %d; want 1, 2", got[0].Version, got[1].Version)
	}
	if !got[0].Equal(testRaw(1)) || !got[1].Equal(testRaw(2)) {
		t.Fatalf("ReadStream() = %+v, %+v; want round-trip equality", got[0], got[1])
	}
}

func TestReadLatestVersion(t *testing.T) {
	repo := NewRepository(newFakeDynamo(), tableName)
	ctx := context.Background()
	if err := repo.AppendToStream(ctx, testRaw(1)); err != nil {
		t.Fatalf("AppendToStream(1) error = %v", err)
	}
	if err := repo.AppendToStream(ctx, testRaw(3)); err != nil {
		t.Fatalf("AppendToStream(3) error = %v", err)
	}

	latest, err := repo.ReadLatestVersion(ctx, testStreamID())
	if err != nil {
		t.Fatalf("ReadLatestVersion() error = %v", err)
	}
	if latest != 3 {
		t.Fatalf("ReadLatestVersion() = %d, want 3", latest)
	}
}

func TestReadLatestVersionEmpty(t *testing.T) {
	repo := NewRepository(newFakeDynamo(), tableName)
	got, err := repo.ReadLatestVersion(context.Background(), testStreamID())
	if err != nil {
		t.Fatalf("ReadLatestVersion() error = %v", err)
	}
	if got != golphin.MinVersion {
		t.Fatalf("ReadLatestVersion() = %d, want MinVersion (%d)", got, golphin.MinVersion)
	}
}

func TestReadStreamEmpty(t *testing.T) {
	repo := NewRepository(newFakeDynamo(), tableName)
	got, err := repo.ReadStream(context.Background(), testStreamID())
	if err != nil {
		t.Fatalf("ReadStream() error = %v", err)
	}
	if got != nil {
		t.Fatalf("ReadStream() = %v, want nil", got)
	}
}

func TestReadStreamFilters(t *testing.T) {
	repo := NewRepository(newFakeDynamo(), tableName)
	ctx := context.Background()
	for _, v := range []int64{1, 2, 3} {
		if err := repo.AppendToStream(ctx, testRaw(v)); err != nil {
			t.Fatalf("AppendToStream(%d) error = %v", v, err)
		}
	}

	after, err := repo.ReadStreamAfterVersion(ctx, testStreamID(), 1)
	if err != nil {
		t.Fatalf("ReadStreamAfterVersion() error = %v", err)
	}
	if versions(after)[0] != 2 || versions(after)[1] != 3 {
		t.Fatalf("ReadStreamAfterVersion() = %v, want [2 3]", versions(after))
	}

	upTo, err := repo.ReadStreamUpToVersion(ctx, testStreamID(), 2)
	if err != nil {
		t.Fatalf("ReadStreamUpToVersion() error = %v", err)
	}
	if versions(upTo)[0] != 1 || versions(upTo)[1] != 2 {
		t.Fatalf("ReadStreamUpToVersion() = %v, want [1 2]", versions(upTo))
	}

	rng, err := repo.ReadStreamRange(ctx, testStreamID(), golphin.NewVersionRange(2, 3))
	if err != nil {
		t.Fatalf("ReadStreamRange() error = %v", err)
	}
	if versions(rng)[0] != 2 || versions(rng)[1] != 3 {
		t.Fatalf("ReadStreamRange() = %v, want [2 3]", versions(rng))
	}
}

func TestReadStreamRangeEmpty(t *testing.T) {
	repo := NewRepository(newFakeDynamo(), tableName)
	got, err := repo.ReadStreamRange(context.Background(), testStreamID(), golphin.NewVersionRange(3, 2))
	if err != nil {
		t.Fatalf("ReadStreamRange() error = %v", err)
	}
	if got != nil {
		t.Fatalf("ReadStreamRange() = %v, want nil", got)
	}
}

func TestAppendDuplicateReturnsConcurrencyError(t *testing.T) {
	repo := NewRepository(newFakeDynamo(), tableName)
	ctx := context.Background()

	if err := repo.AppendToStream(ctx, testRaw(1)); err != nil {
		t.Fatalf("AppendToStream(1) error = %v", err)
	}

	err := repo.AppendToStream(ctx, testRaw(1))
	var conc eventstore.EventStoreOptimisticConcurrencyError
	if !errors.As(err, &conc) {
		t.Fatalf("expected EventStoreOptimisticConcurrencyError, got %v", err)
	}
	if conc.CurrentVersion != 1 {
		t.Fatalf("CurrentVersion = %d, want 1", conc.CurrentVersion)
	}
	if conc.StreamID != testStreamID() {
		t.Fatalf("StreamID = %v, want %v", conc.StreamID, testStreamID())
	}
	if conc.Cause == nil {
		t.Fatal("Cause = nil, want non-nil cause")
	}
}

func TestAppendUsesConditionalExpression(t *testing.T) {
	f := newFakeDynamo()
	repo := NewRepository(f, tableName)
	if err := repo.AppendToStream(context.Background(), testRaw(1)); err != nil {
		t.Fatalf("AppendToStream() error = %v", err)
	}
	if f.lastPut == nil {
		t.Fatal("PutItem not called")
	}
	if aws.ToString(f.lastPut.TableName) != tableName {
		t.Fatalf("TableName = %q, want %q", aws.ToString(f.lastPut.TableName), tableName)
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

func versions(rs []eventstore.RawEventStreamVersion) []golphin.Version {
	out := make([]golphin.Version, len(rs))
	for i, r := range rs {
		out[i] = r.Version
	}
	return out
}
