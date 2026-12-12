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
	"github.com/gustavogitzel/golphin/snapshotstore"
)

const tableName = "test-snapshots"

var testTime = time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)

func testSnapshotID() golphin.AggregateKey {
	return golphin.AggregateKey{AggregateType: "test", AggregateID: "agg-1"}
}

func testRaw(version int64) snapshotstore.RawAggregateSnapshot {
	return snapshotstore.RawAggregateSnapshot{
		SnapshotID: testSnapshotID(),
		Version:    golphin.Version(version),
		Schema:     "avro:test:1",
		Data:       []byte(fmt.Sprintf("snap-%d", version)),
		TakenOn:    testTime,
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
	v := item[attrVersion].(*types.AttributeValueMemberN).Value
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

func (f *fakeDynamo) DeleteItem(_ context.Context, params *dynamodb.DeleteItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.DeleteItemOutput, error) {
	key := f.itemKey(params.Key)
	delete(f.items, key)
	return &dynamodb.DeleteItemOutput{}, nil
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

func TestPersistenceMode(t *testing.T) {
	repo := NewRepository(newFakeDynamo(), tableName)
	if repo.PersistenceMode() != snapshotstore.AllVersions {
		t.Fatalf("PersistenceMode() = %v, want AllVersions", repo.PersistenceMode())
	}
}

func TestSaveAndReadRoundTrip(t *testing.T) {
	repo := NewRepository(newFakeDynamo(), tableName)
	ctx := context.Background()

	if err := repo.SaveSnapshot(ctx, testRaw(1)); err != nil {
		t.Fatalf("SaveSnapshot(1) error = %v", err)
	}
	if err := repo.SaveSnapshot(ctx, testRaw(2)); err != nil {
		t.Fatalf("SaveSnapshot(2) error = %v", err)
	}

	got, err := repo.ReadSnapshot(ctx, testSnapshotID(), 2)
	if err != nil {
		t.Fatalf("ReadSnapshot() error = %v", err)
	}
	if got == nil {
		t.Fatal("ReadSnapshot() = nil, want snapshot")
	}
	if !got.Equal(testRaw(2)) {
		t.Fatalf("ReadSnapshot() = %+v, want %+v", got, testRaw(2))
	}

	missing, err := repo.ReadSnapshot(ctx, testSnapshotID(), 99)
	if err != nil {
		t.Fatalf("ReadSnapshot(99) error = %v", err)
	}
	if missing != nil {
		t.Fatalf("ReadSnapshot(99) = %+v, want nil", missing)
	}
}

func TestReadLatestSnapshot(t *testing.T) {
	repo := NewRepository(newFakeDynamo(), tableName)
	ctx := context.Background()
	for _, v := range []int64{1, 2, 3} {
		if err := repo.SaveSnapshot(ctx, testRaw(v)); err != nil {
			t.Fatalf("SaveSnapshot(%d) error = %v", v, err)
		}
	}

	latest, err := repo.ReadLatestSnapshot(ctx, testSnapshotID())
	if err != nil {
		t.Fatalf("ReadLatestSnapshot() error = %v", err)
	}
	if latest == nil || latest.Version != 3 {
		t.Fatalf("ReadLatestSnapshot() = %+v, want version 3", latest)
	}

	after, err := repo.ReadLatestSnapshotAfterVersion(ctx, testSnapshotID(), 1)
	if err != nil {
		t.Fatalf("ReadLatestSnapshotAfterVersion() error = %v", err)
	}
	if after == nil || after.Version != 3 {
		t.Fatalf("ReadLatestSnapshotAfterVersion() = %+v, want version 3", after)
	}

	upTo, err := repo.ReadLatestSnapshotUpToVersion(ctx, testSnapshotID(), 2)
	if err != nil {
		t.Fatalf("ReadLatestSnapshotUpToVersion() error = %v", err)
	}
	if upTo == nil || upTo.Version != 2 {
		t.Fatalf("ReadLatestSnapshotUpToVersion() = %+v, want version 2", upTo)
	}
}

func TestReadLatestSnapshotAbsent(t *testing.T) {
	repo := NewRepository(newFakeDynamo(), tableName)
	ctx := context.Background()
	for _, fn := range []func() (*snapshotstore.RawAggregateSnapshot, error){
		func() (*snapshotstore.RawAggregateSnapshot, error) {
			return repo.ReadLatestSnapshot(ctx, testSnapshotID())
		},
		func() (*snapshotstore.RawAggregateSnapshot, error) {
			return repo.ReadLatestSnapshotAfterVersion(ctx, testSnapshotID(), 0)
		},
		func() (*snapshotstore.RawAggregateSnapshot, error) {
			return repo.ReadLatestSnapshotUpToVersion(ctx, testSnapshotID(), 10)
		},
	} {
		got, err := fn()
		if err != nil {
			t.Fatalf("latest read error = %v", err)
		}
		if got != nil {
			t.Fatalf("latest read = %+v, want nil", got)
		}
	}
}

func TestReadLatestVersion(t *testing.T) {
	repo := NewRepository(newFakeDynamo(), tableName)
	ctx := context.Background()

	empty, err := repo.ReadLatestVersion(ctx, testSnapshotID())
	if err != nil {
		t.Fatalf("ReadLatestVersion(empty) error = %v", err)
	}
	if empty != golphin.MinVersion {
		t.Fatalf("ReadLatestVersion(empty) = %d, want MinVersion", empty)
	}

	if err := repo.SaveSnapshot(ctx, testRaw(2)); err != nil {
		t.Fatalf("SaveSnapshot(2) error = %v", err)
	}
	if err := repo.SaveSnapshot(ctx, testRaw(5)); err != nil {
		t.Fatalf("SaveSnapshot(5) error = %v", err)
	}

	latest, err := repo.ReadLatestVersion(ctx, testSnapshotID())
	if err != nil {
		t.Fatalf("ReadLatestVersion() error = %v", err)
	}
	if latest != 5 {
		t.Fatalf("ReadLatestVersion() = %d, want 5", latest)
	}
}

func TestSaveDuplicateReturnsConcurrencyError(t *testing.T) {
	repo := NewRepository(newFakeDynamo(), tableName)
	ctx := context.Background()

	if err := repo.SaveSnapshot(ctx, testRaw(1)); err != nil {
		t.Fatalf("SaveSnapshot(1) error = %v", err)
	}

	err := repo.SaveSnapshot(ctx, testRaw(1))
	var conc snapshotstore.SnapshotStoreOptimisticConcurrencyError
	if !errors.As(err, &conc) {
		t.Fatalf("expected SnapshotStoreOptimisticConcurrencyError, got %v", err)
	}
	if conc.CurrentVersion != 1 {
		t.Fatalf("CurrentVersion = %d, want 1", conc.CurrentVersion)
	}
	if conc.SnapshotID != testSnapshotID() {
		t.Fatalf("SnapshotID = %v, want %v", conc.SnapshotID, testSnapshotID())
	}
}

func TestRemoveSnapshot(t *testing.T) {
	repo := NewRepository(newFakeDynamo(), tableName)
	ctx := context.Background()

	if err := repo.SaveSnapshot(ctx, testRaw(1)); err != nil {
		t.Fatalf("SaveSnapshot(1) error = %v", err)
	}
	if err := repo.SaveSnapshot(ctx, testRaw(2)); err != nil {
		t.Fatalf("SaveSnapshot(2) error = %v", err)
	}

	if err := repo.RemoveSnapshot(ctx, testSnapshotID(), 1); err != nil {
		t.Fatalf("RemoveSnapshot(1) error = %v", err)
	}

	if got, _ := repo.ReadSnapshot(ctx, testSnapshotID(), 1); got != nil {
		t.Fatalf("ReadSnapshot(1) = %+v, want nil after remove", got)
	}
	if got, _ := repo.ReadSnapshot(ctx, testSnapshotID(), 2); got == nil {
		t.Fatal("ReadSnapshot(2) = nil, want snapshot after removing version 1")
	}
}

func TestRemoveSnapshots(t *testing.T) {
	repo := NewRepository(newFakeDynamo(), tableName)
	ctx := context.Background()

	for _, v := range []int64{1, 2, 3} {
		if err := repo.SaveSnapshot(ctx, testRaw(v)); err != nil {
			t.Fatalf("SaveSnapshot(%d) error = %v", v, err)
		}
	}

	if err := repo.RemoveSnapshots(ctx, testSnapshotID()); err != nil {
		t.Fatalf("RemoveSnapshots() error = %v", err)
	}

	latest, err := repo.ReadLatestVersion(ctx, testSnapshotID())
	if err != nil {
		t.Fatalf("ReadLatestVersion() error = %v", err)
	}
	if latest != golphin.MinVersion {
		t.Fatalf("ReadLatestVersion() = %d, want MinVersion after RemoveSnapshots", latest)
	}
}

func TestValidateSchema(t *testing.T) {
	repo := NewRepository(newFakeDynamo(), tableName)
	if err := repo.ValidateSchema(context.Background()); err != nil {
		t.Fatalf("ValidateSchema() error = %v", err)
	}
}
