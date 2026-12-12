package sqs

import (
	"context"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"

	"github.com/gustavogitzel/golphin/messaging"
)

// sqsMaxMessageAttributes is the SQS limit for message attributes per publish.
const sqsMaxMessageAttributes = 10

// SQSMessagePublisherClient publishes messages to an AWS SQS queue. It
// implements messaging.MessagePublisherClient.
type SQSMessagePublisherClient struct {
	client SendMessageAPI
}

// NewSQSMessagePublisherClient builds a publisher client from a SQS client.
func NewSQSMessagePublisherClient(client SendMessageAPI) *SQSMessagePublisherClient {
	return &SQSMessagePublisherClient{client: client}
}

// Policy reports the SQS limit of 10 message attributes.
func (c *SQSMessagePublisherClient) Policy() messaging.MessagePublisherClientPolicy {
	return messaging.MessagePublisherClientPolicy{MaxHeadersSupported: sqsMaxMessageAttributes}
}

// Publish sends the message to the endpoint queue. Headers are mapped to SQS
// message attributes, and FIFO queues receive a message group id and a
// deduplication id derived from the message reference.
func (c *SQSMessagePublisherClient) Publish(ctx context.Context, msg messaging.Message, endpoint messaging.Endpoint) error {
	queueURL := endpoint.String()

	attributes := make(map[string]types.MessageAttributeValue, msg.Headers.Len())
	for name, header := range msg.Headers.ToMap() {
		attributes[name] = types.MessageAttributeValue{
			DataType:    aws.String("String"),
			StringValue: aws.String(header.Value),
		}
	}

	input := &sqs.SendMessageInput{
		QueueUrl:          aws.String(queueURL),
		MessageBody:       aws.String(string(msg.Payload)),
		MessageAttributes: attributes,
	}

	if strings.HasSuffix(queueURL, ".fifo") {
		input.MessageGroupId = aws.String(msg.Ref.Key().String())
		input.MessageDeduplicationId = aws.String(msg.Ref.ID().String())
	}

	_, err := c.client.SendMessage(ctx, input)
	return err
}

// Close is a no-op: the SQS client is stateless HTTP and owns no resources.
func (c *SQSMessagePublisherClient) Close() error {
	return nil
}
