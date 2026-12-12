// Package datadog provides the opt-in Datadog instrumentation adapters for
// golphin's infrastructure clients. It mirrors Koffee's Datadog-first monitoring
// stance: the core packages call these helpers at client-construction time, and
// each helper is a no-op unless Enable has been called (via app.WithDatadog).
//
// The golphin core stays vendor-agnostic by construction: this package is the
// single place that imports dd-trace-go contribs. Every helper operates on raw
// library types (net/http, pgxpool, confluent-kafka, aws-sdk-go-v2, go-redis)
// and never on golphin types, so there is no import cycle.
//
// Enable is idempotent and safe to call once at bootstrap. The dd-trace-go
// global tracer must be started separately (the example does it in
// internal/observability) for spans to be reported; the contribs themselves
// read the service name passed to Enable.
package datadog

import (
	"context"
	"net/http"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	ckafka "github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/jackc/pgx/v5/pgxpool"
	goredis "github.com/redis/go-redis/v9"

	"github.com/gustavogitzel/golphin"

	awstrace "gopkg.in/DataDog/dd-trace-go.v1/contrib/aws/aws-sdk-go-v2/aws"
	kafkatrace "gopkg.in/DataDog/dd-trace-go.v1/contrib/confluentinc/confluent-kafka-go/kafka.v2"
	pgxtrace "gopkg.in/DataDog/dd-trace-go.v1/contrib/jackc/pgx.v5"
	httptrace "gopkg.in/DataDog/dd-trace-go.v1/contrib/net/http"
	redistrace "gopkg.in/DataDog/dd-trace-go.v1/contrib/redis/go-redis.v9"
)

var (
	mu          sync.Mutex
	enabled     bool
	serviceName string
)

// Enable turns on Datadog instrumentation for the given service. Call it once at
// bootstrap (app.WithDatadog does). Until enabled, every helper is a no-op.
func Enable(service string) {
	mu.Lock()
	defer mu.Unlock()
	enabled = true
	serviceName = service
}

// Enabled reports whether Datadog instrumentation is enabled.
func Enabled() bool {
	mu.Lock()
	defer mu.Unlock()
	return enabled
}

func service() string {
	mu.Lock()
	defer mu.Unlock()
	return serviceName
}

// WrapHandler wraps an http.Handler with Datadog tracing. It is a no-op unless
// enabled. Prefer NewServeMux for route-level tracing (per-endpoint resource
// names + http.route); WrapHandler is the fallback for a pre-built handler.
func WrapHandler(h http.Handler, resource string) http.Handler {
	if !Enabled() {
		return h
	}
	return httptrace.WrapHandler(h, service(), resource)
}

// NewServeMux builds an HTTP mux. When Datadog is enabled it returns a traced
// mux (per-route resource names like "POST /orders/{id}" and an http.route tag);
// otherwise a plain http.ServeMux. Both satisfy golphin.Mux.
func NewServeMux() golphin.Mux {
	if !Enabled() {
		return http.NewServeMux()
	}
	return httptrace.NewServeMux(httptrace.WithServiceName(service()))
}

// NewPool builds a PostgreSQL pool traced with Datadog. It falls back to a plain
// pgxpool when instrumentation is disabled.
func NewPool(ctx context.Context, url string) (*pgxpool.Pool, error) {
	if !Enabled() {
		return pgxpool.New(ctx, url)
	}
	return pgxtrace.NewPool(ctx, url, pgxtrace.WithServiceName(service()))
}

// AppendAWSMiddleware instruments an aws-sdk-go-v2 config in place so every
// client built from it (S3, DynamoDB, SNS, SQS, ...) is traced. No-op unless
// enabled.
func AppendAWSMiddleware(cfg *aws.Config) {
	if !Enabled() {
		return
	}
	awstrace.AppendMiddleware(cfg, awstrace.WithServiceName(service()))
}

// WrapProducer wraps a raw Kafka producer with Datadog tracing. The caller is
// responsible for checking Enabled and falling back to the raw producer, since
// the wrapped type differs.
func WrapProducer(p *ckafka.Producer) *kafkatrace.Producer {
	return kafkatrace.WrapProducer(p, kafkatrace.WithServiceName(service()))
}

// WrapConsumer wraps a raw Kafka consumer with Datadog tracing. The caller is
// responsible for checking Enabled and falling back to the raw consumer, since
// the wrapped type differs.
func WrapConsumer(c *ckafka.Consumer) *kafkatrace.Consumer {
	return kafkatrace.WrapConsumer(c, kafkatrace.WithServiceName(service()))
}

// WrapRedisClient instruments a go-redis client in place. No-op unless enabled.
func WrapRedisClient(c *goredis.Client) {
	if !Enabled() {
		return
	}
	redistrace.WrapClient(c, redistrace.WithServiceName(service()))
}
