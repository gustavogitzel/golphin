// Package storage provides the persistence datasources: the shared PostgreSQL
// pool and the AWS/Scylla client constructors for the store backends.
package storage

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/gocql/gocql"

	"github.com/gustavogitzel/golphin/datadog"
)

// NewS3Client builds an S3 client from a region and optional endpoint override
// (for LocalStack-like setups).
func NewS3Client(ctx context.Context, region, endpointOverride string) (*s3.Client, error) {
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, loadOptions(region)...)
	if err != nil {
		return nil, err
	}
	datadog.AppendAWSMiddleware(&awsCfg)
	return s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		if endpointOverride != "" {
			o.BaseEndpoint = aws.String(endpointOverride)
			o.UsePathStyle = true
		}
	}), nil
}

// NewDynamoClient builds a DynamoDB client from a region and optional endpoint
// override.
func NewDynamoClient(ctx context.Context, region, endpointOverride string) (*dynamodb.Client, error) {
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, loadOptions(region)...)
	if err != nil {
		return nil, err
	}
	datadog.AppendAWSMiddleware(&awsCfg)
	return dynamodb.NewFromConfig(awsCfg, func(o *dynamodb.Options) {
		if endpointOverride != "" {
			o.BaseEndpoint = aws.String(endpointOverride)
		}
	}), nil
}

// NewScyllaSession builds a Scylla/Cassandra session from contact points and a
// keyspace.
func NewScyllaSession(hosts []string, keyspace string) (*gocql.Session, error) {
	cluster := gocql.NewCluster(hosts...)
	cluster.Keyspace = keyspace
	return cluster.CreateSession()
}

func loadOptions(region string) []func(*awsconfig.LoadOptions) error {
	var opts []func(*awsconfig.LoadOptions) error
	if region != "" {
		opts = append(opts, awsconfig.WithRegion(region))
	}
	return opts
}
