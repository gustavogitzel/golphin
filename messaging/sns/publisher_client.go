package sns

import (
	"context"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	"github.com/aws/aws-sdk-go-v2/service/sns/types"

	"github.com/gustavogitzel/golphin/messaging"
)

// snsMaxMessageAttributes is the SNS limit for message attributes per publish.
const snsMaxMessageAttributes = 10

// SNSMessagePublisherClient publishes messages to AWS SNS topics. It implements
// messaging.MessagePublisherClient.
type SNSMessagePublisherClient struct {
	client PublishAPI
}

// NewSNSMessagePublisherClient builds a publisher client from a SNS client.
func NewSNSMessagePublisherClient(client PublishAPI) *SNSMessagePublisherClient {
	return &SNSMessagePublisherClient{client: client}
}

// Policy reports the SNS limit of 10 message attributes.
func (c *SNSMessagePublisherClient) Policy() messaging.MessagePublisherClientPolicy {
	return messaging.MessagePublisherClientPolicy{MaxHeadersSupported: snsMaxMessageAttributes}
}

// Publish sends the message to the endpoint topic. Headers are mapped to SNS
// message attributes, and FIFO topics receive a message group id and a
// deduplication id derived from the message reference.
func (c *SNSMessagePublisherClient) Publish(ctx context.Context, msg messaging.Message, endpoint messaging.Endpoint) error {
	topicArn := endpoint.String()

	attributes := make(map[string]types.MessageAttributeValue, msg.Headers.Len())
	for name, header := range msg.Headers.ToMap() {
		attributes[name] = types.MessageAttributeValue{
			DataType:    aws.String("String"),
			StringValue: aws.String(header.Value),
		}
	}

	input := &sns.PublishInput{
		TopicArn:          aws.String(topicArn),
		Message:           aws.String(string(msg.Payload)),
		MessageAttributes: attributes,
	}

	if strings.HasSuffix(topicArn, ".fifo") {
		input.MessageGroupId = aws.String(msg.Ref.Key().String())
		input.MessageDeduplicationId = aws.String(msg.Ref.ID().String())
	}

	_, err := c.client.Publish(ctx, input)
	return err
}

// Close is a no-op: the SNS client is stateless HTTP and owns no resources.
func (c *SNSMessagePublisherClient) Close() error {
	return nil
}
