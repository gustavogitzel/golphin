// Package dynamo provides a DynamoDB-backed EventStreamRepository.
// The target table uses a composite key: partition key "id" (string, the stream
// id) and sort key "version" (number). Each stream version is one item carrying
// the attributes id (S), version (N), schema (S), data (B), total_events (N),
// first_event_occurred_on (S, RFC3339Nano) and last_event_occurred_on (S,
// RFC3339Nano).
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
	"github.com/gustavogitzel/golphin/eventstore"
)

// DynamoDB attribute names. "schema" and "data" are DynamoDB reserved words, so
// every expression referencing them goes through an expression attribute name.
const (
	attrID                   = "id"
	attrVersion              = "version"
	attrSchema               = "schema"
	attrData                 = "data"
	attrTotalEvents          = "total_events"
	attrFirstEventOccurredOn = "first_event_occurred_on"
	attrLastEventOccurredOn  = "last_event_occurred_on"
)

// timeFormat is the fixed serialization format for the occurrence times.
const timeFormat = time.RFC3339Nano

// Repository is a DynamoDB-backed EventStreamRepository.
type Repository struct {
	client    DynamoAPI
	tableName string
}

// NewRepository builds a DynamoDB event stream repository for the given table.
// The table name is a trusted identifier set at configuration time.
func NewRepository(client DynamoAPI, tableName string) *Repository {
	return &Repository{client: client, tableName: tableName}
}

// ValidateSchema is a no-op: DynamoDB tables are provisioned out-of-band (e.g.
// by Terraform/CloudFormation), so there is no migration to run at startup.
func (r *Repository) ValidateSchema(context.Context) error {
	return nil
}

// AppendToStream writes a raw stream version. A concurrent write of the same
// stream+version surfaces as an EventStoreOptimisticConcurrencyError carrying
// the current latest version.
func (r *Repository) AppendToStream(ctx context.Context, raw eventstore.RawEventStreamVersion) error {
	_, err := r.client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName:                aws.String(r.tableName),
		Item:                     itemFor(raw),
		ConditionExpression:      aws.String("attribute_not_exists(#version)"),
		ExpressionAttributeNames: map[string]string{"#version": attrVersion},
	})
	if err != nil {
		var ccfe *types.ConditionalCheckFailedException
		if errors.As(err, &ccfe) {
			current, latestErr := r.ReadLatestVersion(ctx, raw.StreamID)
			if latestErr != nil {
				return latestErr
			}
			return eventstore.EventStoreOptimisticConcurrencyError{
				StreamID:       raw.StreamID,
				CurrentVersion: current,
				Cause:          err,
			}
		}
		return err
	}
	return nil
}

// ReadLatestVersion returns the highest version persisted for the stream, or
// golphin.MinVersion when the stream is empty.
func (r *Repository) ReadLatestVersion(ctx context.Context, streamID golphin.AggregateKey) (golphin.Version, error) {
	out, err := r.client.Query(ctx, &dynamodb.QueryInput{
		TableName:                 aws.String(r.tableName),
		KeyConditionExpression:    aws.String("#id = :id"),
		ExpressionAttributeNames:  map[string]string{"#id": attrID},
		ExpressionAttributeValues: map[string]types.AttributeValue{":id": stringValue(streamID.String())},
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

// ReadStream returns the full stream in ascending version order.
func (r *Repository) ReadStream(ctx context.Context, streamID golphin.AggregateKey) ([]eventstore.RawEventStreamVersion, error) {
	return r.readStream(ctx, "#id = :id", map[string]types.AttributeValue{
		":id": stringValue(streamID.String()),
	})
}

// ReadStreamAfterVersion returns the stream versions after the given version.
func (r *Repository) ReadStreamAfterVersion(ctx context.Context, streamID golphin.AggregateKey, version golphin.Version) ([]eventstore.RawEventStreamVersion, error) {
	return r.readStream(ctx, "#id = :id AND #version > :v", map[string]types.AttributeValue{
		":id": stringValue(streamID.String()),
		":v":  versionValue(version),
	})
}

// ReadStreamUpToVersion returns the stream versions up to the given version.
func (r *Repository) ReadStreamUpToVersion(ctx context.Context, streamID golphin.AggregateKey, version golphin.Version) ([]eventstore.RawEventStreamVersion, error) {
	return r.readStream(ctx, "#id = :id AND #version <= :v", map[string]types.AttributeValue{
		":id": stringValue(streamID.String()),
		":v":  versionValue(version),
	})
}

// ReadStreamRange returns the stream versions in the given inclusive range.
func (r *Repository) ReadStreamRange(ctx context.Context, streamID golphin.AggregateKey, rng golphin.VersionRange) ([]eventstore.RawEventStreamVersion, error) {
	if rng.IsEmpty() {
		return nil, nil
	}
	return r.readStream(ctx, "#id = :id AND #version BETWEEN :lo AND :hi", map[string]types.AttributeValue{
		":id": stringValue(streamID.String()),
		":lo": versionValue(rng.Start()),
		":hi": versionValue(rng.End()),
	})
}

// readStream runs the given key-condition query and maps the matching items
// (ascending by sort key, which is DynamoDB's default) to raw stream versions.
// It follows Query pagination via LastEvaluatedKey so results are not silently
// truncated at DynamoDB's 1 MB page boundary.
func (r *Repository) readStream(ctx context.Context, keyCondition string, values map[string]types.AttributeValue) ([]eventstore.RawEventStreamVersion, error) {
	input := &dynamodb.QueryInput{
		TableName:                 aws.String(r.tableName),
		KeyConditionExpression:    aws.String(keyCondition),
		ExpressionAttributeNames:  map[string]string{"#id": attrID, "#version": attrVersion},
		ExpressionAttributeValues: values,
	}
	items, err := queryAll(ctx, r.client, input)
	if err != nil {
		return nil, err
	}
	if len(items) == 0 {
		return nil, nil
	}
	raws := make([]eventstore.RawEventStreamVersion, 0, len(items))
	for _, item := range items {
		raw, err := scanRaw(item)
		if err != nil {
			return nil, err
		}
		raws = append(raws, raw)
	}
	return raws, nil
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

// itemFor serializes a raw stream version into a DynamoDB item.
func itemFor(raw eventstore.RawEventStreamVersion) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{
		attrID:                   stringValue(raw.StreamID.String()),
		attrVersion:              versionValue(raw.Version),
		attrSchema:               stringValue(raw.Schema),
		attrData:                 binaryValue(raw.Data),
		attrTotalEvents:          intValue(raw.TotalEvents),
		attrFirstEventOccurredOn: stringValue(raw.FirstEventOccurredOn.Format(timeFormat)),
		attrLastEventOccurredOn:  stringValue(raw.LastEventOccurredOn.Format(timeFormat)),
	}
}

// scanRaw rebuilds a RawEventStreamVersion from a DynamoDB item.
func scanRaw(item map[string]types.AttributeValue) (eventstore.RawEventStreamVersion, error) {
	streamID, err := stringAttr(item, attrID)
	if err != nil {
		return eventstore.RawEventStreamVersion{}, err
	}
	version, err := numberAttr(item, attrVersion)
	if err != nil {
		return eventstore.RawEventStreamVersion{}, err
	}
	schema, err := stringAttr(item, attrSchema)
	if err != nil {
		return eventstore.RawEventStreamVersion{}, err
	}
	data, err := binaryAttr(item, attrData)
	if err != nil {
		return eventstore.RawEventStreamVersion{}, err
	}
	total, err := intAttr(item, attrTotalEvents)
	if err != nil {
		return eventstore.RawEventStreamVersion{}, err
	}
	first, err := timeAttr(item, attrFirstEventOccurredOn)
	if err != nil {
		return eventstore.RawEventStreamVersion{}, err
	}
	last, err := timeAttr(item, attrLastEventOccurredOn)
	if err != nil {
		return eventstore.RawEventStreamVersion{}, err
	}
	key, err := golphin.ParseAggregateKey(streamID)
	if err != nil {
		return eventstore.RawEventStreamVersion{}, err
	}
	return eventstore.RawEventStreamVersion{
		StreamID:             key,
		Version:              golphin.Version(version),
		Schema:               schema,
		Data:                 data,
		TotalEvents:          total,
		FirstEventOccurredOn: first,
		LastEventOccurredOn:  last,
	}, nil
}

// --- attribute helpers ---

func stringValue(v string) types.AttributeValue {
	return &types.AttributeValueMemberS{Value: v}
}

func versionValue(v golphin.Version) types.AttributeValue {
	return &types.AttributeValueMemberN{Value: strconv.FormatInt(v.ToInt64(), 10)}
}

func intValue(v int) types.AttributeValue {
	return &types.AttributeValueMemberN{Value: strconv.Itoa(v)}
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

func intAttr(item map[string]types.AttributeValue, name string) (int, error) {
	v, err := numberAttr(item, name)
	if err != nil {
		return 0, err
	}
	return int(v), nil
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
var _ eventstore.EventStreamRepository = (*Repository)(nil)
