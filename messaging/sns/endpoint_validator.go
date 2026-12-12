package sns

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sns"

	"github.com/gustavogitzel/golphin/messaging"
)

// SnsEndpointValidatorClient validates an SNS endpoint (topic): it checks the
// topic exists via GetTopicAttributes. It implements messaging.EndpointValidatorClient.
type SnsEndpointValidatorClient struct {
	client AttributesAPI
}

// NewSnsEndpointValidatorClient builds an endpoint validator client.
func NewSnsEndpointValidatorClient(client AttributesAPI) *SnsEndpointValidatorClient {
	return &SnsEndpointValidatorClient{client: client}
}

// Validate calls GetTopicAttributes for the topic ARN; a non-nil error (e.g.
// topic not found) is returned as-is.
func (c *SnsEndpointValidatorClient) Validate(ctx context.Context, endpoint messaging.Endpoint) error {
	_, err := c.client.GetTopicAttributes(ctx, &sns.GetTopicAttributesInput{TopicArn: aws.String(endpoint.String())})
	return err
}

// Close is a no-op: the SNS client is stateless HTTP and owns no resources.
func (c *SnsEndpointValidatorClient) Close() error {
	return nil
}
