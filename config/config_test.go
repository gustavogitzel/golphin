package config

import (
	"strings"
	"testing"
)

func TestParseDecodesFullConfig(t *testing.T) {
	data := []byte(`
golphin:
  event-store:
    endpoints:
      - base-path: /orders
        aggregate-type: order
        serialization:
          encoding: json
          provider: jackson
  snapshot-store:
    endpoints:
      - base-path: /orders
        aggregate-type: order
        serialization:
          encoding: json
          provider: jackson
  command-bus:
    enabled: true
    messaging:
      publishers:
        - config: kafka
          endpoint: commands
          serialization:
            encoding: binary
            provider: avro
      configs:
        - name: kafka
          kafka:
            bootstrap-servers:
              - localhost:9092
            client-id: golphin-api
            group-id: golphin-api
            properties:
              security.protocol: PLAINTEXT
          endpoint-validation:
            enabled: true
            cache-ttl: 30s
  mutex:
    client: redis
    redis:
      consistency-level: all
      service-prefix: golphin
      command-timeout: 1s
      socket-timeout: 2s
      addresses:
        - localhost:6379
`)

	cfg, err := Parse(data)
	if err != nil {
		t.Fatalf("Parse() error = %v", err)
	}

	if len(cfg.Golphin.EventStore.Endpoints) != 1 {
		t.Fatalf("event-store endpoints = %d, want 1", len(cfg.Golphin.EventStore.Endpoints))
	}
	ep := cfg.Golphin.EventStore.Endpoints[0]
	if ep.BasePath != "/orders" {
		t.Errorf("event-store base-path = %q, want /orders", ep.BasePath)
	}
	if ep.AggregateType != "order" {
		t.Errorf("event-store aggregate-type = %q, want order", ep.AggregateType)
	}
	if ep.Serialization.Encoding != "json" || ep.Serialization.Provider != "jackson" {
		t.Errorf("event-store serialization = %+v, want json/jackson", ep.Serialization)
	}

	if len(cfg.Golphin.SnapshotStore.Endpoints) != 1 {
		t.Fatalf("snapshot-store endpoints = %d, want 1", len(cfg.Golphin.SnapshotStore.Endpoints))
	}

	if !cfg.Golphin.CommandBus.Enabled {
		t.Error("command-bus enabled = false, want true")
	}
	pub := cfg.Golphin.CommandBus.Messaging.Publishers
	if len(pub) != 1 {
		t.Fatalf("command-bus publishers = %d, want 1", len(pub))
	}
	if pub[0].Config != "kafka" || pub[0].Endpoint != "commands" {
		t.Errorf("publisher = %+v, want kafka/commands", pub[0])
	}
	if pub[0].Serialization.Encoding != "binary" || pub[0].Serialization.Provider != "avro" {
		t.Errorf("publisher serialization = %+v, want binary/avro", pub[0].Serialization)
	}

	cfgs := cfg.Golphin.CommandBus.Messaging.Configs
	if len(cfgs) != 1 {
		t.Fatalf("command-bus configs = %d, want 1", len(cfgs))
	}
	k := cfgs[0]
	if k.Name != "kafka" {
		t.Errorf("config name = %q, want kafka", k.Name)
	}
	if len(k.Kafka.BootstrapServers) != 1 || k.Kafka.BootstrapServers[0] != "localhost:9092" {
		t.Errorf("bootstrap-servers = %v, want [localhost:9092]", k.Kafka.BootstrapServers)
	}
	if k.Kafka.ClientID != "golphin-api" {
		t.Errorf("client-id = %q, want golphin-api", k.Kafka.ClientID)
	}
	if k.Kafka.GroupID != "golphin-api" {
		t.Errorf("group-id = %q, want golphin-api", k.Kafka.GroupID)
	}
	if k.Kafka.Properties["security.protocol"] != "PLAINTEXT" {
		t.Errorf("properties security.protocol = %q, want PLAINTEXT", k.Kafka.Properties["security.protocol"])
	}
	if !k.EndpointValidation.Enabled {
		t.Error("endpoint-validation enabled = false, want true")
	}
	if k.EndpointValidation.CacheTTL != "30s" {
		t.Errorf("endpoint-validation cache-ttl = %q, want 30s", k.EndpointValidation.CacheTTL)
	}

	m := cfg.Golphin.Mutex
	if m.Client != "redis" {
		t.Errorf("mutex client = %q, want redis", m.Client)
	}
	if m.Redis.ConsistencyLevel != "all" {
		t.Errorf("mutex redis consistency-level = %q, want all", m.Redis.ConsistencyLevel)
	}
	if m.Redis.ServicePrefix != "golphin" {
		t.Errorf("mutex redis service-prefix = %q, want golphin", m.Redis.ServicePrefix)
	}
	if m.Redis.CommandTimeout != "1s" || m.Redis.SocketTimeout != "2s" {
		t.Errorf("mutex redis timeouts = %q/%q, want 1s/2s", m.Redis.CommandTimeout, m.Redis.SocketTimeout)
	}
	if len(m.Redis.Addresses) != 1 || m.Redis.Addresses[0] != "localhost:6379" {
		t.Errorf("mutex redis addresses = %v, want [localhost:6379]", m.Redis.Addresses)
	}
}

func TestMessagingConfigsAggregatesAcrossBuses(t *testing.T) {
	data := []byte(`
golphin:
  command-bus:
    messaging:
      configs:
        - name: kafka
          kafka: {client-id: a, bootstrap-servers: [localhost:9092]}
  event-bus:
    messaging:
      configs:
        - name: kafka
          kafka: {client-id: b, bootstrap-servers: [localhost:9092]}
  snapshot-bus:
    messaging:
      configs:
        - name: kafka
          kafka: {client-id: c, bootstrap-servers: [localhost:9092]}
`)

	cfg, err := Parse(data)
	if err != nil {
		t.Fatalf("Parse() error = %v", err)
	}

	cfgs := cfg.MessagingConfigs()
	if len(cfgs) != 3 {
		t.Fatalf("MessagingConfigs() = %d, want 3", len(cfgs))
	}
}

func TestParseDecodesStoreRegistry(t *testing.T) {
	data := []byte(`
golphin:
  event-store:
    registry:
      - id: primary
        aggregate-types:
          - order
        serialization:
          encoding: binary
          provider: avro
        persistence:
          validate-schema-on-init: true
          r2dbc:
            postgresql:
              table-name: order_event_stream
  snapshot-store:
    registry:
      - id: primary
        aggregate-types:
          - order
        serialization:
          encoding: binary
          provider: avro
        persistence:
          validate-schema-on-init: true
          r2dbc:
            postgresql:
              table-name: order_snapshot
`)

	cfg, err := Parse(data)
	if err != nil {
		t.Fatalf("Parse() error = %v", err)
	}

	es := cfg.Golphin.EventStore.Registry
	if len(es) != 1 {
		t.Fatalf("event-store registry = %d, want 1", len(es))
	}
	if es[0].ID != "primary" {
		t.Errorf("event-store id = %q, want primary", es[0].ID)
	}
	if len(es[0].AggregateTypes) != 1 || es[0].AggregateTypes[0] != "order" {
		t.Errorf("event-store aggregate-types = %v, want [order]", es[0].AggregateTypes)
	}
	if es[0].Serialization.Encoding != "binary" || es[0].Serialization.Provider != "avro" {
		t.Errorf("event-store serialization = %+v, want binary/avro", es[0].Serialization)
	}
	if !es[0].Persistence.ValidateSchemaOnInit {
		t.Error("event-store validate-schema-on-init = false, want true")
	}
	if got := es[0].Persistence.R2dbc.Postgresql.TableName; got != "order_event_stream" {
		t.Errorf("event-store table-name = %q, want order_event_stream", got)
	}

	ss := cfg.Golphin.SnapshotStore.Registry
	if len(ss) != 1 || ss[0].Persistence.R2dbc.Postgresql.TableName != "order_snapshot" {
		t.Fatalf("snapshot-store registry = %+v, want order_snapshot", ss)
	}
}

func TestParseDecodesBusRouting(t *testing.T) {
	data := []byte(`
golphin:
  command-bus:
    enabled: true
    in-memory:
      dispatchers:
        - command-types:
            - pay_order
    messaging:
      publishers:
        - config: kafka
          endpoint: order.commands
          command-types:
            - create_order
          serialization:
            encoding: binary
            provider: avro
  event-bus:
    in-memory:
      dispatchers:
        - event-types:
            - order_paid
    messaging:
      publishers:
        - config: kafka
          endpoint: order.events
          event-types:
            - order_created
          serialization:
            encoding: binary
            provider: avro
  event-stream-bus:
    messaging:
      publishers:
        - config: kafka
          endpoint: order.event-streams
          aggregate-types:
            - order
          serialization:
            encoding: binary
            provider: avro
`)

	cfg, err := Parse(data)
	if err != nil {
		t.Fatalf("Parse() error = %v", err)
	}

	cb := cfg.Golphin.CommandBus
	if !cb.Enabled {
		t.Error("command-bus enabled = false, want true")
	}
	if len(cb.InMemory.Dispatchers) != 1 || len(cb.InMemory.Dispatchers[0].CommandTypes) != 1 || cb.InMemory.Dispatchers[0].CommandTypes[0] != "pay_order" {
		t.Errorf("command-bus in-memory = %+v, want pay_order", cb.InMemory.Dispatchers)
	}
	if len(cb.Messaging.Publishers) != 1 || len(cb.Messaging.Publishers[0].CommandTypes) != 1 || cb.Messaging.Publishers[0].CommandTypes[0] != "create_order" {
		t.Errorf("command-bus publishers = %+v, want create_order", cb.Messaging.Publishers)
	}

	eb := cfg.Golphin.EventBus
	if len(eb.InMemory.Dispatchers) != 1 || len(eb.InMemory.Dispatchers[0].EventTypes) != 1 || eb.InMemory.Dispatchers[0].EventTypes[0] != "order_paid" {
		t.Errorf("event-bus in-memory = %+v, want order_paid", eb.InMemory.Dispatchers)
	}
	if len(eb.Messaging.Publishers) != 1 || len(eb.Messaging.Publishers[0].EventTypes) != 1 || eb.Messaging.Publishers[0].EventTypes[0] != "order_created" {
		t.Errorf("event-bus publishers = %+v, want order_created", eb.Messaging.Publishers)
	}

	esb := cfg.Golphin.EventStreamBus
	if len(esb.Messaging.Publishers) != 1 || len(esb.Messaging.Publishers[0].AggregateTypes) != 1 || esb.Messaging.Publishers[0].AggregateTypes[0] != "order" {
		t.Errorf("event-stream-bus publishers = %+v, want aggregate order", esb.Messaging.Publishers)
	}
}

func TestParseDecodesSubscriber(t *testing.T) {
	data := []byte(`
golphin:
  command-bus:
    messaging:
      subscribers:
        - config: kafka
          endpoint: order.commands
          workers: 3
          poll-timeout: 2s
          poll-size: 50
          buffer-size: 20
          max-concurrency: 4
          commit-interval: 5s
          serialization:
            encoding: binary
            provider: avro
`)

	cfg, err := Parse(data)
	if err != nil {
		t.Fatalf("Parse() error = %v", err)
	}

	subs := cfg.Golphin.CommandBus.Messaging.Subscribers
	if len(subs) != 1 {
		t.Fatalf("subscribers = %d, want 1", len(subs))
	}
	s := subs[0]
	if s.Config != "kafka" || s.Endpoint != "order.commands" {
		t.Errorf("subscriber config/endpoint = %q/%q, want kafka/order.commands", s.Config, s.Endpoint)
	}
	if s.Workers != 3 || s.PollTimeout != "2s" || s.PollSize != 50 || s.BufferSize != 20 || s.MaxConcurrency != 4 || s.CommitInterval != "5s" {
		t.Errorf("subscriber fields = %+v, want workers=3 poll=2s size=50 buf=20 conc=4 commit=5s", s)
	}
	if s.Serialization.Encoding != "binary" || s.Serialization.Provider != "avro" {
		t.Errorf("subscriber serialization = %+v, want binary/avro", s.Serialization)
	}
}

func TestParseRejectsUnknownFields(t *testing.T) {
	data := []byte("golphin:\n  command-bus:\n    bogus-field: true\n")
	if _, err := Parse(data); err == nil {
		t.Fatal("Parse() accepted unknown field, want error")
	}
}

func TestParseEmptyYAMLYieldsZeroConfig(t *testing.T) {
	cfg, err := Parse([]byte(""))
	if err != nil {
		t.Fatalf("Parse() error = %v", err)
	}
	if len(cfg.MessagingConfigs()) != 0 {
		t.Errorf("empty config has %d messaging configs, want 0", len(cfg.MessagingConfigs()))
	}
}

func TestParseRejectsMalformedYAML(t *testing.T) {
	if _, err := Parse([]byte("\tbad: [unclosed")); err == nil {
		t.Fatal("Parse() accepted malformed YAML, want error")
	}
}

func TestLoadMissingFile(t *testing.T) {
	if _, err := Load("/nonexistent/golphin/config.yaml"); err == nil {
		t.Fatal("Load() of missing file returned nil error")
	}
}

func TestParseDecodesFromReader(t *testing.T) {
	cfg, err := Parse([]byte("golphin:\n  event-store:\n    endpoints: []\n"))
	if err != nil {
		t.Fatalf("Parse() error = %v", err)
	}
	if len(cfg.Golphin.EventStore.Endpoints) != 0 {
		t.Errorf("event-store endpoints = %d, want 0", len(cfg.Golphin.EventStore.Endpoints))
	}
}

// Ensure the error messages are actionable.
func TestParseErrorWrapsMessage(t *testing.T) {
	_, err := Parse([]byte("golphin:\n  command-bus:\n    messaging:\n      unknown: 1\n"))
	if err == nil {
		t.Fatal("Parse() returned nil error")
	}
	if !strings.Contains(err.Error(), "unknown") {
		t.Errorf("error %q does not mention the offending field", err)
	}
}

func TestParseDecodesSchemaStoreNestedAndExtras(t *testing.T) {
	data := []byte(`
golphin:
  event-store:
    registry:
      - id: primary
        aggregate-types:
          - order
        access-control:
          read:
            when: always
            allow-failure: true
          write:
            when: fail
            allow-failure: false
            constraints:
              max-event-stream-size: 1000
              max-event-stream-version-size: 500
              max-event-stream-version-size-in-bytes: 1048576
        serialization:
          encoding: binary
          provider: avro
          base64: true
          compress: lz4
          schema-store:
            validate-schema-on-init: true
            scylla:
              table-name: schema
              keyspace-name: golphin
        persistence:
          validate-schema-on-init: true
          mode: all-versions
          in-memory:
            maximum-size: 100
            expire-after-write: 5m
            record-stats: true
  command-bus:
    messaging:
      publishers:
        - config: kafka
          endpoint: order.commands
          type: router
          enabled: true
          excluded-headers:
            - x-internal
          default-headers:
            - name: x-source
              value: golphin
          command-types:
            - create_order
      subscribers:
        - config: kafka
          endpoint: order.commands
          workers: 2
          max-threads: 4
          ignore-ordering: true
          error-handlers:
            - on-errors:
                - "*"
              retries: 3
              action: retry
              wait-before-retry:
                initial-delay: 100ms
                max-delay: 5s
                strategy: fibonacci
  query-bus:
    in-memory:
      dispatchers:
        - query-types:
            - get_order
  snapshotter:
    thresholds:
      - threshold: 5
        aggregate-type: order
    endpoints:
      - base-path: /orders
        aggregate-type: order
  event-relay:
    enabled: true
    workers: 1
    batch-size: 500
    instance-ttl: 30s
    worker-delays:
      default-delay:
        initial-delay: 2s
        strategy: fixed
      empty-delay:
        initial-delay: 5s
        strategy: fixed
      error-delay:
        initial-delay: 5s
        strategy: fixed
    persistence:
      validate-schema-on-init: true
      r2dbc:
        postgresql:
          table-name: event_stream
          cdc-table-name: event_stream_cdc
    endpoints:
      - base-path: /orders
        aggregate-type: order
  snapshot-relay:
    enabled: true
    persistence:
      r2dbc:
        postgresql:
          table-name: snapshot
`)
	cfg, err := Parse(data)
	if err != nil {
		t.Fatalf("Parse() error = %v", err)
	}

	// Schema store is now nested under serialization and aggregated.
	ss := cfg.Golphin.SchemaStoreConfig()
	if ss == nil {
		t.Fatal("SchemaStoreConfig() = nil, want scylla schema store")
	}
	if ss.Backend() != "scylla" || ss.Scylla.TableName != "schema" {
		t.Fatalf("schema store = %+v, want scylla/schema", ss)
	}

	es := cfg.Golphin.EventStore.Registry[0]
	if es.AccessControl.Read.When != "always" || !es.AccessControl.Read.AllowFailure {
		t.Fatalf("access-control read = %+v, want always/allow-failure", es.AccessControl.Read)
	}
	if es.AccessControl.Write.When != "fail" || es.AccessControl.Write.Constraints == nil {
		t.Fatalf("access-control write = %+v, want fail/constraints", es.AccessControl.Write)
	}
	if got := *es.AccessControl.Write.Constraints; got.MaxEventStreamSize != 1000 || got.MaxEventStreamVersionSize != 500 || got.MaxEventStreamVersionSizeInBytes != 1048576 {
		t.Fatalf("access-control write constraints = %+v, want 1000/500/1048576", got)
	}
	if !es.Serialization.Base64 || es.Serialization.Compress != "lz4" {
		t.Fatalf("serialization = %+v, want base64+lz4", es.Serialization)
	}
	if es.Persistence.Mode != "all-versions" {
		t.Fatalf("persistence mode = %q, want all-versions", es.Persistence.Mode)
	}
	if es.Persistence.InMemory == nil || es.Persistence.InMemory.MaximumSize != 100 {
		t.Fatalf("in-memory = %+v, want maximum-size 100", es.Persistence.InMemory)
	}

	pub := cfg.Golphin.CommandBus.Messaging.Publishers[0]
	if pub.Type != "router" || pub.Endpoint != "order.commands" || len(pub.ExcludedHeaders) != 1 || len(pub.DefaultHeaders) != 1 {
		t.Fatalf("publisher = %+v, want router/order.commands/excluded+default headers", pub)
	}
	sub := cfg.Golphin.CommandBus.Messaging.Subscribers[0]
	if sub.MaxThreads != 4 || !sub.IgnoreOrdering || len(sub.ErrorHandlers) != 1 {
		t.Fatalf("subscriber = %+v, want max-threads 4/ignore-ordering/error-handler", sub)
	}
	if sub.ErrorHandlers[0].WaitBeforeRetry.Strategy != "fibonacci" {
		t.Fatalf("error handler backoff = %+v, want fibonacci", sub.ErrorHandlers[0].WaitBeforeRetry)
	}

	if len(cfg.Golphin.QueryBus.InMemory.Dispatchers) != 1 {
		t.Fatalf("query-bus dispatchers = %d, want 1", len(cfg.Golphin.QueryBus.InMemory.Dispatchers))
	}
	if len(cfg.Golphin.Snapshotter.Thresholds) != 1 || cfg.Golphin.Snapshotter.Thresholds[0].Threshold != 5 {
		t.Fatalf("snapshotter thresholds = %+v, want threshold 5", cfg.Golphin.Snapshotter.Thresholds)
	}
	if !cfg.Golphin.EventRelay.Enabled || cfg.Golphin.EventRelay.BatchSize != 500 {
		t.Fatalf("event-relay = %+v, want enabled/batch 500", cfg.Golphin.EventRelay)
	}
	if cfg.Golphin.EventRelay.Persistence.R2dbc.Postgresql.CdcTableName != "event_stream_cdc" {
		t.Fatalf("event-relay cdc-table-name = %q, want event_stream_cdc", cfg.Golphin.EventRelay.Persistence.R2dbc.Postgresql.CdcTableName)
	}
	if !cfg.Golphin.SnapshotRelay.Enabled {
		t.Fatalf("snapshot-relay enabled = false, want true")
	}
}

func TestValidateRejectsKafkaWithoutBootstrapServers(t *testing.T) {
	cfg, err := Parse([]byte(`
golphin:
  command-bus:
    messaging:
      configs:
        - name: kafka
          kafka:
            client-id: golphin
`))
	if err != nil {
		t.Fatalf("Parse() error = %v", err)
	}
	if err := cfg.Validate(); err == nil {
		t.Fatal("Validate() accepted kafka config without bootstrap-servers, want error")
	}
}

func TestValidateRejectsSubscriberWithoutEndpoint(t *testing.T) {
	cfg, err := Parse([]byte(`
golphin:
  command-bus:
    messaging:
      configs:
        - name: kafka
          kafka:
            bootstrap-servers: [localhost:9092]
            client-id: golphin
      subscribers:
        - config: kafka
`))
	if err != nil {
		t.Fatalf("Parse() error = %v", err)
	}
	if err := cfg.Validate(); err == nil {
		t.Fatal("Validate() accepted subscriber without endpoint, want error")
	}
}

func TestParseStrictFailsOnIncompleteConfig(t *testing.T) {
	_, err := Parse([]byte(`
golphin:
  strict: true
  command-bus:
    messaging:
      configs:
        - name: kafka
          kafka:
            client-id: golphin
`))
	if err == nil {
		t.Fatal("Parse() strict accepted incomplete config, want error")
	}
}

func TestParseLenientAcceptsIncompleteConfig(t *testing.T) {
	if _, err := Parse([]byte(`
golphin:
  command-bus:
    messaging:
      configs:
        - name: kafka
          kafka:
            client-id: golphin
`)); err != nil {
		t.Fatalf("Parse() lenient error = %v", err)
	}
}
