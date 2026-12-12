// Package dynamo provides a DynamoDB-backed SnapshotRepository.
// The target table uses a composite key: partition key "id" (string, the
// snapshot id) and sort key "version" (number). Each snapshot version is one
// item carrying the attributes id (S), version (N), schema (S), data (B) and
// taken_on (S, RFC3339Nano).
package dynamo

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/gustavogitzel/golphin"
	"github.com/gustavogitzel/golphin/snapshotstore"
)

// DynamoDB attribute names. "schema" and "data" are DynamoDB reserved words, so
// every expression referencing them goes through an expression attribute name.
const (
	attrID      = "id"
	attrVersion = "version"
	attrSchema  = "schema"
	attrData    = "data"
	attrTakenOn = "taken_on"
)

// timeFormat is the fixed serialization format for the taken-on time.
const timeFormat = time.RFC3339Nano

// Repository is a DynamoDB-backed SnapshotRepository. It always persists in the
// AllVersions mode: every snapshot version is kept as a separate item.
type Repository struct {
	client    DynamoAPI
	tableName string
}

// NewRepository builds a DynamoDB snapshot repository for the given table. The
// table name is a trusted identifier set at configuration time.
func NewRepository(client DynamoAPI, tableName string) *Repository {
	return &Repository{client: client, tableName: tableName}
}

// PersistenceMode returns the AllVersions constant: DynamoDB keeps every
// snapshot version as a separate item.
func (r *Repository) PersistenceMode() snapshotstore.SnapshotPersistenceMode {
	return snapshotstore.AllVersions
}

// ValidateSchema is a no-op: DynamoDB tables are provisioned out-of-band (e.g.
// by Terraform/CloudFormation), so there is no migration to run at startup.
func (r *Repository) ValidateSchema(context.Context) error {
	return nil
}

// SaveSnapshot writes a snapshot. A concurrent write of the same snapshot
// surfaces as a SnapshotStoreOptimisticConcurrencyError carrying the current
// latest version.
func (r *Repository) SaveSnapshot(ctx context.Context, raw snapshotstore.RawAggregateSnapshot) error {
	_, err := r.client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName:                aws.String(r.tableName),
		Item:                     itemFor(raw),
		ConditionExpression:      aws.String("attribute_not_exists(#version)"),
		ExpressionAttributeNames: map[string]string{"#version": attrVersion},
	})
	if err != nil {
		var ccfe *types.ConditionalCheckFailedException
		if errors.As(err, &ccfe) {
			current, latestErr := r.ReadLatestVersion(ctx, raw.SnapshotID)
			if latestErr != nil {
				return latestErr
			}
			return snapshotstore.SnapshotStoreOptimisticConcurrencyError{
				SnapshotID:     raw.SnapshotID,
				CurrentVersion: current,
				Cause:          err,
			}
		}
		return err
	}
	return nil
}

// ReadSnapshot returns the snapshot at the given version, or nil when absent.
func (r *Repository) ReadSnapshot(ctx context.Context, id golphin.AggregateKey, version golphin.Version) (*snapshotstore.RawAggregateSnapshot, error) {
	out, err := r.client.GetItem(ctx, &dynamodb.GetItemInput{
		TableName: aws.String(r.tableName),
		Key: map[string]types.AttributeValue{
			attrID:      stringValue(id.String()),
			attrVersion: versionValue(version),
		},
	})
	if err != nil {
		return nil, err
	}
	if len(out.Item) == 0 {
		return nil, nil
	}
	return scanRaw(out.Item)
}

// ReadLatestSnapshot returns the highest-version snapshot, or nil when absent.
func (r *Repository) ReadLatestSnapshot(ctx context.Context, id golphin.AggregateKey) (*snapshotstore.RawAggregateSnapshot, error) {
	return r.readOne(ctx, "#id = :id", map[string]types.AttributeValue{
		":id": stringValue(id.String()),
	})
}

// ReadLatestSnapshotAfterVersion returns the highest-version snapshot after the
// given version, or nil when absent.
func (r *Repository) ReadLatestSnapshotAfterVersion(ctx context.Context, id golphin.AggregateKey, version golphin.Version) (*snapshotstore.RawAggregateSnapshot, error) {
	return r.readOne(ctx, "#id = :id AND #version > :v", map[string]types.AttributeValue{
		":id": stringValue(id.String()),
		":v":  versionValue(version),
	})
}

// ReadLatestSnapshotUpToVersion returns the highest-version snapshot up to the
// given version, or nil when absent.
func (r *Repository) ReadLatestSnapshotUpToVersion(ctx context.Context, id golphin.AggregateKey, version golphin.Version) (*snapshotstore.RawAggregateSnapshot, error) {
	return r.readOne(ctx, "#id = :id AND #version <= :v", map[string]types.AttributeValue{
		":id": stringValue(id.String()),
		":v":  versionValue(version),
	})
}

// ReadLatestVersion returns the highest persisted snapshot version, or
// golphin.MinVersion when absent.
func (r *Repository) ReadLatestVersion(ctx context.Context, id golphin.AggregateKey) (golphin.Version, error) {
	out, err := r.client.Query(ctx, &dynamodb.QueryInput{
		TableName:                 aws.String(r.tableName),
		KeyConditionExpression:    aws.String("#id = :id"),
		ExpressionAttributeNames:  map[string]string{"#id": attrID},
		ExpressionAttributeValues: map[string]types.AttributeValue{":id": stringValue(id.String())},
		ScanIndexForward:          aws.Bool(false),
		Limit:                     aws.Int32(1),
	})
	if err != nil {
		return golphin.MinVersion, err
	}
	if len(out.Items) == 0 {
		return golphin.MinVersion, nil
	}
	raw, err := scanRaw(out.Items[0])
	if err != nil {
		return golphin.MinVersion, err
	}
	return raw.Version, nil
}

// RemoveSnapshot deletes the snapshot at the given version.
func (r *Repository) RemoveSnapshot(ctx context.Context, id golphin.AggregateKey, version golphin.Version) error {
	_, err := r.client.DeleteItem(ctx, &dynamodb.DeleteItemInput{
		TableName: aws.String(r.tableName),
		Key: map[string]types.AttributeValue{
			attrID:      stringValue(id.String()),
			attrVersion: versionValue(version),
		},
	})
	return err
}

// RemoveSnapshots deletes all snapshots of the aggregate.
func (r *Repository) RemoveSnapshots(ctx context.Context, id golphin.AggregateKey) error {
	input := &dynamodb.QueryInput{
		TableName:                 aws.String(r.tableName),
		KeyConditionExpression:    aws.String("#id = :id"),
		ExpressionAttributeNames:  map[string]string{"#id": attrID},
		ExpressionAttributeValues: map[string]types.AttributeValue{":id": stringValue(id.String())},
	}
	items, err := queryAll(ctx, r.client, input)
	if err != nil {
		return err
	}
	for _, item := range items {
		raw, err := scanRaw(item)
		if err != nil {
			return err
		}
		if err := r.RemoveSnapshot(ctx, id, raw.Version); err != nil {
			return err
		}
	}
	return nil
}

// readOne runs a latest-first query limited to one result and maps it to a
// snapshot, or returns nil when absent.
func (r *Repository) readOne(ctx context.Context, keyCondition string, values map[string]types.AttributeValue) (*snapshotstore.RawAggregateSnapshot, error) {
	out, err := r.client.Query(ctx, &dynamodb.QueryInput{
		TableName:                 aws.String(r.tableName),
		KeyConditionExpression:    aws.String(keyCondition),
		ExpressionAttributeNames:  map[string]string{"#id": attrID, "#version": attrVersion},
		ExpressionAttributeValues: values,
		ScanIndexForward:          aws.Bool(false),
		Limit:                     aws.Int32(1),
	})
	if err != nil {
		return nil, err
	}
	if len(out.Items) == 0 {
		return nil, nil
	}
	return scanRaw(out.Items[0])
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

// itemFor serializes a raw aggregate snapshot into a DynamoDB item.
func itemFor(raw snapshotstore.RawAggregateSnapshot) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{
		attrID:      stringValue(raw.SnapshotID.String()),
		attrVersion: versionValue(raw.Version),
		attrSchema:  stringValue(raw.Schema),
		attrData:    binaryValue(raw.Data),
		attrTakenOn: stringValue(raw.TakenOn.Format(timeFormat)),
	}
}

// scanRaw rebuilds a RawAggregateSnapshot from a DynamoDB item.
func scanRaw(item map[string]types.AttributeValue) (*snapshotstore.RawAggregateSnapshot, error) {
	snapshotID, err := stringAttr(item, attrID)
	if err != nil {
		return nil, err
	}
	version, err := numberAttr(item, attrVersion)
	if err != nil {
		return nil, err
	}
	schema, err := stringAttr(item, attrSchema)
	if err != nil {
		return nil, err
	}
	data, err := binaryAttr(item, attrData)
	if err != nil {
		return nil, err
	}
	takenOn, err := timeAttr(item, attrTakenOn)
	if err != nil {
		return nil, err
	}
	key, err := golphin.ParseAggregateKey(snapshotID)
	if err != nil {
		return nil, err
	}
	return &snapshotstore.RawAggregateSnapshot{
		SnapshotID: key,
		Version:    golphin.Version(version),
		Schema:     schema,
		Data:       data,
		TakenOn:    takenOn,
	}, nil
}

// --- attribute helpers ---

func stringValue(v string) types.AttributeValue {
	return &types.AttributeValueMemberS{Value: v}
}

func versionValue(v golphin.Version) types.AttributeValue {
	return &types.AttributeValueMemberN{Value: strconv.FormatInt(v.ToInt64(), 10)}
}

func binaryValue(v []byte) types.AttributeValue {
	return &types.AttributeValueMemberB{Value: v}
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

func binaryAttr(item map[string]types.AttributeValue, name string) ([]byte, error) {
	av, ok := item[name]
	if !ok {
		return nil, fmt.Errorf("missing attribute %q", name)
	}
	b, ok := av.(*types.AttributeValueMemberB)
	if !ok {
		return nil, fmt.Errorf("attribute %q is not binary", name)
	}
	return b.Value, nil
}

func numberAttr(item map[string]types.AttributeValue, name string) (int64, error) {
	av, ok := item[name]
	if !ok {
		return 0, fmt.Errorf("missing attribute %q", name)
	}
	n, ok := av.(*types.AttributeValueMemberN)
	if !ok {
		return 0, fmt.Errorf("attribute %q is not a number", name)
	}
	v, err := strconv.ParseInt(n.Value, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("attribute %q has invalid number %q: %w", name, n.Value, err)
	}
	return v, nil
}

func timeAttr(item map[string]types.AttributeValue, name string) (time.Time, error) {
	s, err := stringAttr(item, name)
	if err != nil {
		return time.Time{}, err
	}
	t, err := time.Parse(timeFormat, s)
	if err != nil {
		return time.Time{}, fmt.Errorf("attribute %q has invalid time %q: %w", name, s, err)
	}
	return t, nil
}

// Compile-time interface compliance.
var _ snapshotstore.SnapshotRepository = (*Repository)(nil)
