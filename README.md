# golphin

`golphin` is a Go framework for **Event Sourcing**, **CQRS**, **distributed messaging**, **transactional outbox relays**, and **read-model projections**, with built-in YAML configuration autoconfiguration and observability (Prometheus, OpenTelemetry, Zap, and opt-in Datadog).

## Requirements

- Go `1.27+` (see [go.mod](go.mod))
- Docker & Docker Compose (optional, for running the local infrastructure stack in [`example/`](example))

## Installation

```bash
go get github.com/gustavogitzel/golphin
```

## Architecture & Packages

| Package | Purpose |
| --- | --- |
| `github.com/gustavogitzel/golphin` | DDD core: `AggregateID`, `AggregateKey`, `AggregateRoot`, `Event`, `EventStreamVersion`, `Version`, `AggregateRegistry`, causal correlation metadata, and shared errors |
| [`app`](app) | Application bootstrap (`app.Bootstrap`) wiring storage, schema store, event/snapshot stores, distributed mutex, health checks, and metrics from YAML config |
| [`config`](config) | YAML configuration loader (`config.Load`) and typed schemas for stores, buses, messaging backends, relays, snapshotter, and mutex |
| [`eventsourcing`](eventsourcing) | Event-sourced aggregates (`EventSourcedInstance`, `EventSourcedRepository`, `EventSourcedCommandHandler`, `CommandEventStreamCollector`) |
| [`commandbus`](commandbus) | Command bus, handler/dispatcher registries, in-memory & messaging adapters, distributed mutex middleware, logging/metrics/tracing middlewares |
| [`querybus`](querybus) | Query bus (`DispatchAndReturn`), handler/dispatcher registries, in-memory adapter, logging/metrics middlewares |
| [`eventbus`](eventbus) | Event bus and EventStream bus, correlation propagation, eventstore/snapshotter handlers, in-memory & messaging adapters |
| [`snapshotbus`](snapshotbus) | Snapshot bus, handler/dispatcher registries, snapshotstore handler, in-memory & messaging adapters |
| [`eventstore`](eventstore) | Event store registry, access control/policies, HTTP read endpoints, and backends (`postgresql`, `dynamo`, `s3`, `scylla`, `inmemory`) |
| [`snapshotstore`](snapshotstore) | Snapshot store registry, access control/policies, HTTP read endpoints, and backends (`postgresql`, `dynamo`, `s3`, `scylla`, `inmemory`) |
| [`snapshotter`](snapshotter) | Threshold-based aggregate snapshotting and HTTP trigger endpoints |
| [`projection`](projection) | Global ordered event-store projection manager with checkpointing, replay, admin endpoints (`projection/endpoints`), and backends (`postgres`, `inmemory`) |
| [`relay`](relay) | Transactional outbox relay workers for event streams (`relay/eventstream`) and snapshots (`relay/snapshot`) with `postgres` and `inmemory` stores |
| [`serialization`](serialization) | Serialization providers (`avro`, `json`, `protobuf`), LZ4 compression, schema compatibility checks, and `schemastore` (`postgresql`, `dynamo`, `s3`, `scylla`) |
| [`messaging`](messaging) | Publisher/subscriber/consumer abstractions, DLQ & backoff retry policies (`backoff`), Schema Registry integration, and backends (`kafka`, `sns`, `sqs`) |
| [`mutex`](mutex) | Distributed locking abstraction with `redis` (RedLock) backend |
| [`health`](health) | Kubernetes-style `/health/live` and `/health/ready` HTTP endpoints |
| [`logging`](logging), [`metrics`](metrics), [`tracing`](tracing), [`datadog`](datadog) | Vendor-agnostic logging (`zap`), metrics (`prometheus`), OpenTelemetry tracing facades, and opt-in Datadog instrumentation |
| [`monitoring`](monitoring) & [`cmd/monitoring`](cmd/monitoring) | Monitoring-as-code generator that inspects a Go binary via `go list -deps` and renders Datadog dashboards and error-rate monitors |
| [`golphintest`](golphintest) | BDD-style given/when/expect fixtures (`AggregateFixture` and `CommandFixture`) for testing aggregates and command handlers |

## Running Tests

Run the full Go test suite from the repository root:

```bash
go test ./...
```

Run `go vet`:

```bash
go vet ./...
```

> Note: Database/integration tests such as `example/internal/projection` (`TestRebuildIsDeterministic`) skip automatically when `-short` is passed or when PostgreSQL is not reachable (`GOLPHIN_TEST_POSTGRES_URL`, defaulting to `postgres://golphin:golphin@localhost:5432/golphin`).

## Example Stack (`example/`)

The [`example/`](example) directory contains a complete Order bounded-context demo wired with PostgreSQL, Apache Kafka (KRaft), Confluent Schema Registry, Redis, LocalStack (S3 + SQS), Prometheus, and Datadog Agent across 7 standalone deployments:

| Deployment | Port | Role |
| --- | --- | --- |
| `api` | `:8080` | HTTP write/read API, store read endpoints, and query bus |
| `worker` | `:8081` | Consumes commands (Kafka/Avro & SQS/JSON/Protobuf) and appends events/outbox |
| `snapshot` | `:8082` | Consumes event streams and writes threshold-based snapshots + outbox |
| `internalizer` | `:8083` | Consumes event streams and persists/re-publishes internalized events |
| `snapshot-relay` | `:8084` | Polls `snapshot_outbox` and publishes snapshots to Kafka |
| `event-relay` | `:8085` | Polls `event_outbox` and publishes stream versions & events to Kafka |
| `projection` | `:8087` | Folds `order_event_stream` into `order_summary` read model + admin replay endpoints |

### Quick Start (Example)

```bash
cd example

# Optional: configure Datadog keys if applying monitors/dashboards or exporting telemetry
cp .env.example .env

# Start infrastructure (PostgreSQL, Kafka, Schema Registry, Redis, LocalStack, Prometheus, Datadog Agent)
# and build + run all 7 apps:
make run
```

Useful `example/Makefile` targets:

- `make infra` / `make down` / `make down-all` — start or stop local Docker infrastructure
- `make build` — compile all 7 apps into `example/bin/`
- `make run-<app>` — run a single deployment (e.g., `make run-api`, `make run-worker`, `make run-projection`)
- `make stop` — stop running example binaries and infrastructure
- `make monitoring` — render Datadog dashboards and monitors for all 7 deployments into `example/dashboards/`

Run `make help` inside `example/` to see all targets.

## Monitoring-as-Code CLI

`cmd/monitoring` inspects a target Go package's `golphin` imports and generates Datadog dashboard and monitor JSON files:

```bash
go run ./cmd/monitoring -service worker -out ./dashboards ./example/cmd/worker
```

Pass `-apply` (with `DD_API_KEY` and `DD_APP_KEY` set) to push the rendered dashboard and monitors to the Datadog API.
