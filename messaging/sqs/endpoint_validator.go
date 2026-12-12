package sqs

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"

	"github.com/gustavogitzel/golphin/messaging"
)

// SqsEndpointValidatorClient validates an SQS queue endpoint by querying its
// attributes. It implements messaging.EndpointValidatorClient.
type SqsEndpointValidatorClient struct {
	client AttributesAPI
}

// NewSqsEndpointValidatorClient builds an endpoint validator client.
func NewSqsEndpointValidatorClient(client AttributesAPI) *SqsEndpointValidatorClient {
	return &SqsEndpointValidatorClient{client: client}
}

// Validate resolves the queue attributes to confirm the endpoint exists.
func (c *SqsEndpointValidatorClient) Validate(ctx context.Context, endpoint messaging.Endpoint) error {
	_, err := c.client.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{QueueUrl: aws.String(endpoint.String())})
	return err
}

// Close is a no-op: the SQS client is stateless HTTP and owns no resources.
func (c *SqsEndpointValidatorClient) Close() error {
	return nil
}
