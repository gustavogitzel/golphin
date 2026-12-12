// Package sqs provides the concrete AWS SQS client adapters for the messaging
// core: a consumer client, a consumer client factory, a publisher client and an
// endpoint validator, all backed by aws-sdk-go-v2.
package sqs

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/service/sqs"
)

// SQSAPI is the minimal subset of the SQS client used by the consumer. It is
// satisfied by *sqs.Client.
type SQSAPI interface {
	ReceiveMessage(ctx context.Context, params *sqs.ReceiveMessageInput, optFns ...func(*sqs.Options)) (*sqs.ReceiveMessageOutput, error)
	DeleteMessage(ctx context.Context, params *sqs.DeleteMessageInput, optFns ...func(*sqs.Options)) (*sqs.DeleteMessageOutput, error)
	DeleteMessageBatch(ctx context.Context, params *sqs.DeleteMessageBatchInput, optFns ...func(*sqs.Options)) (*sqs.DeleteMessageBatchOutput, error)
}

// SendMessageAPI is the minimal subset of the SQS client used by the publisher.
// It is satisfied by *sqs.Client.
type SendMessageAPI interface {
	SendMessage(ctx context.Context, params *sqs.SendMessageInput, optFns ...func(*sqs.Options)) (*sqs.SendMessageOutput, error)
}

// AttributesAPI is the minimal subset of the SQS client used by the endpoint
// validator. It is satisfied by *sqs.Client.
type AttributesAPI interface {
	GetQueueAttributes(ctx context.Context, params *sqs.GetQueueAttributesInput, optFns ...func(*sqs.Options)) (*sqs.GetQueueAttributesOutput, error)
}
