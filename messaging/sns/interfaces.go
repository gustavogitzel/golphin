// Package sns provides the concrete AWS SNS client adapters for the messaging
// core: a publisher client backed by aws-sdk-go-v2.
package sns

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/service/sns"
)

// PublishAPI is the minimal SNS publish surface the framework uses. It is
// introduced so the publisher client can be tested with a fake and so
// decorators can wrap the underlying client. *sns.Client satisfies it.
type PublishAPI interface {
	Publish(ctx context.Context, params *sns.PublishInput, optFns ...func(*sns.Options)) (*sns.PublishOutput, error)
}

// AttributesAPI is the minimal SNS attributes surface the framework uses. It is
// introduced so the endpoint validator client can be tested with a fake.
// *sns.Client satisfies it.
type AttributesAPI interface {
	GetTopicAttributes(ctx context.Context, params *sns.GetTopicAttributesInput, optFns ...func(*sns.Options)) (*sns.GetTopicAttributesOutput, error)
}
