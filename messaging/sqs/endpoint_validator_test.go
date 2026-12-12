package sqs

import (
	"context"
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"

	"github.com/gustavogitzel/golphin/messaging"
)

type fakeAttributesAPI struct {
	getFn     func(ctx context.Context, params *sqs.GetQueueAttributesInput, optFns ...func(*sqs.Options)) (*sqs.GetQueueAttributesOutput, error)
	lastInput *sqs.GetQueueAttributesInput
}

func (f *fakeAttributesAPI) GetQueueAttributes(ctx context.Context, params *sqs.GetQueueAttributesInput, optFns ...func(*sqs.Options)) (*sqs.GetQueueAttributesOutput, error) {
	f.lastInput = params
	if f.getFn != nil {
		return f.getFn(ctx, params, optFns...)
	}
	return &sqs.GetQueueAttributesOutput{}, nil
}

func TestEndpointValidatorValidate(t *testing.T) {
	api := &fakeAttributesAPI{}
	client := NewSqsEndpointValidatorClient(api)
	endpoint := messaging.Endpoint("https://sqs.us-east-1.amazonaws.com/123456789012/orders")

	if err := client.Validate(context.Background(), endpoint); err != nil {
		t.Fatalf("validate: %v", err)
	}
	if api.lastInput == nil {
		t.Fatalf("GetQueueAttributes not called")
	}
	if aws.ToString(api.lastInput.QueueUrl) != string(endpoint) {
		t.Fatalf("QueueUrl = %q, want %q", aws.ToString(api.lastInput.QueueUrl), endpoint)
	}
}

func TestEndpointValidatorValidateError(t *testing.T) {
	sentinel := errors.New("boom")
	api := &fakeAttributesAPI{
		getFn: func(ctx context.Context, params *sqs.GetQueueAttributesInput, optFns ...func(*sqs.Options)) (*sqs.GetQueueAttributesOutput, error) {
			return nil, sentinel
		},
	}
	client := NewSqsEndpointValidatorClient(api)

	err := client.Validate(context.Background(), messaging.Endpoint("q"))
	if !errors.Is(err, sentinel) {
		t.Fatalf("validate error = %v, want %v", err, sentinel)
	}
}
