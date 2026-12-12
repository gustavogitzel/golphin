package kafka

import (
	"context"
	"fmt"
	"strconv"

	ckafka "github.com/confluentinc/confluent-kafka-go/v2/kafka"

	"github.com/gustavogitzel/golphin/messaging"
)

const minInSyncReplicasConfig = "min.insync.replicas"

// KafkaEndpointValidatorClient validates a Kafka endpoint (topic): it checks
// that the topic exists, has enough in-sync replicas, and that every partition
// leader is reachable. It implements messaging.EndpointValidatorClient.
type KafkaEndpointValidatorClient struct {
	clientFactory            KafkaClientFactory
	nodeValidatorMiddlewares []KafkaNodeValidatorMiddleware
	admin                    Admin
}

// NewKafkaEndpointValidatorClient builds an endpoint validator client.
func NewKafkaEndpointValidatorClient(clientFactory KafkaClientFactory, nodeValidatorMiddlewares ...KafkaNodeValidatorMiddleware) (*KafkaEndpointValidatorClient, error) {
	admin, err := clientFactory.CreateAdmin(nil)
	if err != nil {
		return nil, err
	}
	return &KafkaEndpointValidatorClient{
		clientFactory:            clientFactory,
		nodeValidatorMiddlewares: nodeValidatorMiddlewares,
		admin:                    admin,
	}, nil
}

// Validate checks the endpoint topic and its partition leaders.
func (c *KafkaEndpointValidatorClient) Validate(ctx context.Context, endpoint messaging.Endpoint) error {
	leaders, err := c.validateTopic(ctx, endpoint.String())
	if err != nil {
		return err
	}
	for _, node := range leaders {
		if err := c.validateNode(ctx, node); err != nil {
			return err
		}
	}
	return nil
}

// Close closes the admin client.
func (c *KafkaEndpointValidatorClient) Close() error {
	c.admin.Close()
	return nil
}

// validateTopic returns the leader node of every partition after checking the
// in-sync replica count.
func (c *KafkaEndpointValidatorClient) validateTopic(ctx context.Context, topicName string) ([]ckafka.Node, error) {
	minInSyncReplicas, err := c.minInSyncReplicas(ctx, topicName)
	if err != nil {
		return nil, err
	}

	topic := topicName
	metadata, err := c.admin.GetMetadata(&topic, false, defaultTimeoutMs)
	if err != nil {
		return nil, err
	}
	topicMetadata, ok := metadata.Topics[topicName]
	if !ok {
		return nil, fmt.Errorf("topic '%s' not found", topicName)
	}

	brokers := make(map[int32]ckafka.Node, len(metadata.Brokers))
	for _, broker := range metadata.Brokers {
		brokers[broker.ID] = ckafka.Node{ID: int(broker.ID), Host: broker.Host, Port: broker.Port}
	}

	leaders := make([]ckafka.Node, 0, len(topicMetadata.Partitions))
	for _, partition := range topicMetadata.Partitions {
		if len(partition.Isrs) < minInSyncReplicas {
			return nil, fmt.Errorf(
				"the topic %s has less in-sync replicas (%d) for partition %d than the minimum configured (%d)",
				topicName, len(partition.Isrs), partition.ID, minInSyncReplicas,
			)
		}
		node, ok := brokers[partition.Leader]
		if !ok {
			return nil, fmt.Errorf("node ID %d is not available in the cluster", partition.Leader)
		}
		leaders = append(leaders, node)
	}
	return leaders, nil
}

func (c *KafkaEndpointValidatorClient) minInSyncReplicas(ctx context.Context, topicName string) (int, error) {
	resource := ckafka.ConfigResource{Type: ckafka.ResourceTopic, Name: topicName}
	results, err := c.admin.DescribeConfigs(ctx, []ckafka.ConfigResource{resource})
	if err != nil {
		return 0, err
	}
	if len(results) == 0 || results[0].Error.Code() != ckafka.ErrNoError {
		return 0, fmt.Errorf("topic '%s' not found", topicName)
	}
	entry, ok := results[0].Config[minInSyncReplicasConfig]
	if !ok {
		return 0, fmt.Errorf("missing config %s for topic %s", minInSyncReplicasConfig, topicName)
	}
	minInSyncReplicas, err := strconv.Atoi(entry.Value)
	if err != nil {
		return 0, err
	}
	return minInSyncReplicas, nil
}

// validateNode connects to the node (via a dedicated admin) and verifies it is
// present in the cluster, applying the node validator middlewares.
func (c *KafkaEndpointValidatorClient) validateNode(ctx context.Context, node ckafka.Node) error {
	execution := NodeValidateFunc(func(ctx context.Context) error {
		admin, err := c.clientFactory.CreateAdmin(&node)
		if err != nil {
			return err
		}
		defer admin.Close()

		cluster, err := admin.DescribeCluster(ctx)
		if err != nil {
			return err
		}
		for _, n := range cluster.Nodes {
			if n.ID == node.ID {
				return nil
			}
		}
		return fmt.Errorf("node ID %d is not available in the cluster", node.ID)
	})

	for i := len(c.nodeValidatorMiddlewares) - 1; i >= 0; i-- {
		execution = c.nodeValidatorMiddlewares[i](node, execution)
	}
	return execution(ctx)
}
