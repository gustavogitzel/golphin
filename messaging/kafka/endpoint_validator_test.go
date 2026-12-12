package kafka

import (
	"context"
	"testing"

	ckafka "github.com/confluentinc/confluent-kafka-go/v2/kafka"

	"github.com/gustavogitzel/golphin/messaging"
)

type mockClientFactory struct {
	adminFn func(*ckafka.Node) (Admin, error)
}

func (f *mockClientFactory) KafkaProperties() map[string]string { return nil }
func (f *mockClientFactory) CreateAdmin(node *ckafka.Node) (Admin, error) {
	if f.adminFn != nil {
		return f.adminFn(node)
	}
	return &mockAdmin{}, nil
}
func (f *mockClientFactory) CreateProducer() (Producer, error) { return nil, nil }
func (f *mockClientFactory) CreateConsumer(messaging.WorkerID, int) (Consumer, error) {
	return nil, nil
}

func minISRConfig(value string) ckafka.ConfigResourceResult {
	return ckafka.ConfigResourceResult{
		Config: map[string]ckafka.ConfigEntryResult{minInSyncReplicasConfig: {Value: value}},
	}
}

func TestValidateTopicInsufficientISR(t *testing.T) {
	admin := &mockAdmin{
		describeConfFn: func(_ context.Context, _ []ckafka.ConfigResource) ([]ckafka.ConfigResourceResult, error) {
			return []ckafka.ConfigResourceResult{minISRConfig("2")}, nil
		},
		metadataFn: func(_ *string, _ bool, _ int) (*ckafka.Metadata, error) {
			return &ckafka.Metadata{
				Topics: map[string]ckafka.TopicMetadata{
					"orders": {Partitions: []ckafka.PartitionMetadata{{ID: 0, Leader: 1, Isrs: []int32{1}}}},
				},
			}, nil
		},
	}
	c := &KafkaEndpointValidatorClient{admin: admin}

	if _, err := c.validateTopic(context.Background(), "orders"); err == nil {
		t.Fatal("expected insufficient ISR error")
	}
}

func TestValidateTopicNotFound(t *testing.T) {
	admin := &mockAdmin{
		describeConfFn: func(_ context.Context, _ []ckafka.ConfigResource) ([]ckafka.ConfigResourceResult, error) {
			return []ckafka.ConfigResourceResult{minISRConfig("2")}, nil
		},
		metadataFn: func(_ *string, _ bool, _ int) (*ckafka.Metadata, error) {
			return &ckafka.Metadata{Topics: map[string]ckafka.TopicMetadata{}}, nil
		},
	}
	c := &KafkaEndpointValidatorClient{admin: admin}

	if _, err := c.validateTopic(context.Background(), "orders"); err == nil {
		t.Fatal("expected topic not found error")
	}
}

func TestValidateTopicSuccess(t *testing.T) {
	admin := &mockAdmin{
		describeConfFn: func(_ context.Context, _ []ckafka.ConfigResource) ([]ckafka.ConfigResourceResult, error) {
			return []ckafka.ConfigResourceResult{minISRConfig("2")}, nil
		},
		metadataFn: func(_ *string, _ bool, _ int) (*ckafka.Metadata, error) {
			return &ckafka.Metadata{
				Brokers: []ckafka.BrokerMetadata{{ID: 1, Host: "b1", Port: 9092}},
				Topics: map[string]ckafka.TopicMetadata{
					"orders": {Partitions: []ckafka.PartitionMetadata{{ID: 0, Leader: 1, Isrs: []int32{1, 2}}}},
				},
			}, nil
		},
	}
	c := &KafkaEndpointValidatorClient{admin: admin}

	leaders, err := c.validateTopic(context.Background(), "orders")
	if err != nil {
		t.Fatalf("validateTopic: %v", err)
	}
	if len(leaders) != 1 || leaders[0].ID != 1 || leaders[0].Host != "b1" {
		t.Fatalf("leaders = %+v, want [{ID:1 Host:b1}]", leaders)
	}
}

func TestValidateNode(t *testing.T) {
	factory := &mockClientFactory{
		adminFn: func(node *ckafka.Node) (Admin, error) {
			return &mockAdmin{
				describeClustFn: func(_ context.Context) (ckafka.DescribeClusterResult, error) {
					return ckafka.DescribeClusterResult{
						Nodes: []ckafka.Node{{ID: 1, Host: "b1", Port: 9092}},
					}, nil
				},
			}, nil
		},
	}
	c := &KafkaEndpointValidatorClient{clientFactory: factory}

	if err := c.validateNode(context.Background(), ckafka.Node{ID: 1}); err != nil {
		t.Fatalf("validateNode(1): %v", err)
	}

	factoryMissing := &mockClientFactory{
		adminFn: func(node *ckafka.Node) (Admin, error) {
			return &mockAdmin{
				describeClustFn: func(_ context.Context) (ckafka.DescribeClusterResult, error) {
					return ckafka.DescribeClusterResult{Nodes: []ckafka.Node{{ID: 2}}}, nil
				},
			}, nil
		},
	}
	cMissing := &KafkaEndpointValidatorClient{clientFactory: factoryMissing}
	if err := cMissing.validateNode(context.Background(), ckafka.Node{ID: 1}); err == nil {
		t.Fatal("expected node not available error")
	}
}
