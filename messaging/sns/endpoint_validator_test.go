package sns

import (
	"context"
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/sns"

	"github.com/gustavogitzel/golphin/messaging"
)

type fakeAttributesAPI struct {
	captured *sns.GetTopicAttributesInput
	output   *sns.GetTopicAttributesOutput
	err      error
}

func (f *fakeAttributesAPI) GetTopicAttributes(_ context.Context, params *sns.GetTopicAttributesInput, _ ...func(*sns.Options)) (*sns.GetTopicAttributesOutput, error) {
	f.captured = params
	return f.output, f.err
}

func TestValidateCallsGetTopicAttributesWithTopicArn(t *testing.T) {
	api := &fakeAttributesAPI{output: &sns.GetTopicAttributesOutput{}}
	client := NewSnsEndpointValidatorClient(api)

	endpoint := messaging.Endpoint("arn:aws:sns:us-east-1:123456789012:my-topic")
	if err := client.Validate(context.Background(), endpoint); err != nil {
		t.Fatalf("Validate() error = %v", err)
	}

	if api.captured == nil {
		t.Fatal("Validate() did not call GetTopicAttributes")
	}
	if got := awsStringValue(api.captured.TopicArn); got != endpoint.String() {
		t.Fatalf("TopicArn = %q, want %q", got, endpoint.String())
	}
}

func TestValidatePropagatesError(t *testing.T) {
	want := errors.New("boom")
	api := &fakeAttributesAPI{err: want}
	client := NewSnsEndpointValidatorClient(api)

	if err := client.Validate(context.Background(), messaging.Endpoint("arn")); err != want {
		t.Fatalf("Validate() error = %v, want %v", err, want)
	}
}

func TestEndpointValidatorCloseReturnsNil(t *testing.T) {
	client := NewSnsEndpointValidatorClient(&fakeAttributesAPI{})
	if err := client.Close(); err != nil {
		t.Fatalf("Close() error = %v, want nil", err)
	}
}
