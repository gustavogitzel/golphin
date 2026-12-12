// Package monitoring generates Datadog dashboards and monitors ("monitoring as
// code") from the metrics the golphin framework exposes. A MetricGroup is one
// framework module (commandbus, eventstore, ...); the CLI detects which groups a
// binary uses (via `go list -deps`) and renders one dashboard + one error-rate
// monitor per detected group.
package monitoring

import (
	"sort"
	"strings"
)

// MetricKind classifies a metric by its Datadog type.
type MetricKind int

const (
	Counter MetricKind = iota
	Timer
	Gauge
)

// Metric is one framework metric exposed to Datadog.
type Metric struct {
	// Name is the full metric name (e.g. "golphin.commandbus.command.dispatcher.total.counter").
	Name string
	// Title is the human label shown on the dashboard widget.
	Title string
	// Kind is the metric type (counter/timer/gauge).
	Kind MetricKind
}

// MetricGroup is one framework module and its metrics.
type MetricGroup struct {
	// ID is the stable identifier (the package's first path segment).
	ID string
	// Title is the human dashboard title.
	Title string
	// Metrics are the metrics this module exposes.
	Metrics []Metric
}

// Groups lists every framework module with its metrics. A group is included only
// when the module actually exposes metrics (so `go list -deps` detection can map
// an imported package to a renderable group).
var Groups = []MetricGroup{
	{
		ID:    "commandbus",
		Title: "Command Bus",
		Metrics: []Metric{
			counter("golphin.commandbus.command.dispatcher.total.counter", "Dispatched Commands"),
			counter("golphin.commandbus.command.dispatcher.successful.counter", "Successful Dispatches"),
			counter("golphin.commandbus.command.dispatcher.failed.counter", "Failed Dispatches"),
			counter("golphin.commandbus.command.handler.total.counter", "Handled Commands"),
			counter("golphin.commandbus.command.handler.successful.counter", "Successful Handles"),
			counter("golphin.commandbus.command.handler.failed.counter", "Failed Handles"),
			timer("golphin.commandbus.command.dispatcher.total.timer", "Dispatcher Latency"),
			timer("golphin.commandbus.command.handler.total.timer", "Handler Latency"),
		},
	},
	{
		ID:    "eventbus",
		Title: "Event Bus",
		Metrics: []Metric{
			counter("golphin.eventbus.event.dispatcher.total.counter", "Dispatched Events"),
			counter("golphin.eventbus.event.dispatcher.failed.counter", "Failed Event Dispatches"),
			counter("golphin.eventbus.event.handler.total.counter", "Handled Events"),
			counter("golphin.eventbus.event.handler.failed.counter", "Failed Event Handles"),
			counter("golphin.eventbus.eventstream.dispatcher.total.counter", "Dispatched Event Streams"),
			counter("golphin.eventbus.eventstream.dispatcher.failed.counter", "Failed Stream Dispatches"),
			counter("golphin.eventbus.eventstream.handler.total.counter", "Handled Event Streams"),
			counter("golphin.eventbus.eventstream.handler.failed.counter", "Failed Stream Handles"),
			timer("golphin.eventbus.event.dispatcher.total.timer", "Event Dispatcher Latency"),
			timer("golphin.eventbus.event.handler.total.timer", "Event Handler Latency"),
		},
	},
	{
		ID:    "querybus",
		Title: "Query Bus",
		Metrics: []Metric{
			counter("golphin.querybus.query.dispatcher.total.counter", "Dispatched Queries"),
			counter("golphin.querybus.query.dispatcher.failed.counter", "Failed Query Dispatches"),
			counter("golphin.querybus.query.handler.total.counter", "Handled Queries"),
			counter("golphin.querybus.query.handler.failed.counter", "Failed Query Handles"),
			timer("golphin.querybus.query.dispatcher.total.timer", "Query Dispatcher Latency"),
			timer("golphin.querybus.query.handler.total.timer", "Query Handler Latency"),
		},
	},
	{
		ID:    "snapshotbus",
		Title: "Snapshot Bus",
		Metrics: []Metric{
			counter("golphin.snapshotbus.snapshot.dispatcher.total.counter", "Dispatched Snapshots"),
			counter("golphin.snapshotbus.snapshot.dispatcher.failed.counter", "Failed Snapshot Dispatches"),
			counter("golphin.snapshotbus.snapshot.handler.total.counter", "Handled Snapshots"),
			counter("golphin.snapshotbus.snapshot.handler.failed.counter", "Failed Snapshot Handles"),
			timer("golphin.snapshotbus.snapshot.dispatcher.total.timer", "Snapshot Dispatcher Latency"),
			timer("golphin.snapshotbus.snapshot.handler.total.timer", "Snapshot Handler Latency"),
		},
	},
	{
		ID:    "eventstore",
		Title: "Event Store",
		Metrics: []Metric{
			counter("golphin.eventstore.eventstream.append.total.counter", "Appends"),
			counter("golphin.eventstore.eventstream.append.failed.counter", "Failed Appends"),
			counter("golphin.eventstore.eventstream.load.total.counter", "Loads"),
			counter("golphin.eventstore.eventstream.load.failed.counter", "Failed Loads"),
			counter("golphin.eventstore.eventstream.version.find.total.counter", "Version Finds"),
			counter("golphin.eventstore.eventstream.version.find.failed.counter", "Failed Version Finds"),
			timer("golphin.eventstore.eventstream.append.total.timer", "Append Latency"),
			timer("golphin.eventstore.eventstream.load.total.timer", "Load Latency"),
		},
	},
	{
		ID:    "snapshotstore",
		Title: "Snapshot Store",
		Metrics: []Metric{
			counter("golphin.snapshotstore.snapshot.find.total.counter", "Snapshot Finds"),
			counter("golphin.snapshotstore.snapshot.find.failed.counter", "Failed Snapshot Finds"),
			counter("golphin.snapshotstore.snapshot.remove.total.counter", "Snapshot Removes"),
			counter("golphin.snapshotstore.snapshot.remove.failed.counter", "Failed Snapshot Removes"),
			timer("golphin.snapshotstore.snapshot.find.total.timer", "Snapshot Find Latency"),
			timer("golphin.snapshotstore.snapshot.remove.total.timer", "Snapshot Remove Latency"),
		},
	},
	{
		ID:    "schemastore",
		Title: "Schema Store",
		Metrics: []Metric{
			counter("golphin.serialization.schemastore.get.total.counter", "Schema Gets"),
			counter("golphin.serialization.schemastore.get.failed.counter", "Failed Schema Gets"),
			counter("golphin.serialization.schemastore.register.total.counter", "Schema Registers"),
			counter("golphin.serialization.schemastore.register.failed.counter", "Failed Schema Registers"),
			timer("golphin.serialization.schemastore.get.total.timer", "Schema Get Latency"),
			timer("golphin.serialization.schemastore.register.total.timer", "Schema Register Latency"),
		},
	},
	{
		ID:    "serialization",
		Title: "Serialization",
		Metrics: []Metric{
			counter("golphin.serialization.serializer.total.counter", "Serializations"),
			counter("golphin.serialization.serializer.failed.counter", "Failed Serializations"),
			counter("golphin.serialization.deserializer.total.counter", "Deserializations"),
			counter("golphin.serialization.deserializer.failed.counter", "Failed Deserializations"),
			timer("golphin.serialization.serializer.total.timer", "Serializer Latency"),
			timer("golphin.serialization.deserializer.total.timer", "Deserializer Latency"),
		},
	},
	{
		ID:    "mutex",
		Title: "Mutex",
		Metrics: []Metric{
			counter("golphin.mutex.lock.total.counter", "Locks"),
			counter("golphin.mutex.lock.failed.counter", "Failed Locks"),
			counter("golphin.mutex.release.total.counter", "Releases"),
			counter("golphin.mutex.release.failed.counter", "Failed Releases"),
			counter("golphin.mutex.redis.command.total.counter", "Redis Commands"),
			counter("golphin.mutex.redis.command.failed.counter", "Failed Redis Commands"),
			gauge("golphin.mutex.redis.connections.available.gauge", "Available Redis Connections"),
			gauge("golphin.mutex.redis.connections.unavailable.gauge", "Unavailable Redis Connections"),
			timer("golphin.mutex.lock.total.timer", "Lock Latency"),
			timer("golphin.mutex.release.total.timer", "Release Latency"),
		},
	},
	{
		ID:    "messaging",
		Title: "Messaging",
		Metrics: []Metric{
			counter("golphin.messaging.publisher.total.counter", "Published Messages"),
			counter("golphin.messaging.publisher.failed.counter", "Failed Publishes"),
			counter("golphin.messaging.consumer.processing.message.total.counter", "Processed Messages"),
			counter("golphin.messaging.consumer.processing.message.failed.counter", "Failed Message Processing"),
			counter("golphin.messaging.consumer.commit.message.total.counter", "Committed Messages"),
			counter("golphin.messaging.consumer.commit.message.failed.counter", "Failed Commits"),
			gauge("golphin.messaging.consumer.worker.running.gauge", "Running Workers"),
			gauge("golphin.messaging.consumer.concurrency.usage.gauge", "Concurrency In Use"),
			gauge("golphin.messaging.consumer.poll.usage.gauge", "Poll Usage"),
			timer("golphin.messaging.consumer.processing.message.total.timer", "Processing Latency"),
			timer("golphin.messaging.publisher.delay.timer", "Publisher Delay"),
		},
	},
	{
		ID:    "relay",
		Title: "Relay",
		Metrics: []Metric{
			counter("golphin.relay.batch.total.counter", "Batches"),
			counter("golphin.relay.batch.failed.counter", "Failed Batches"),
			counter("golphin.relay.entries.total.counter", "Relayed Entries"),
			gauge("golphin.relay.outbox.size.gauge", "Outbox Size"),
			gauge("golphin.relay.outbox.lag.gauge", "Outbox Lag"),
			timer("golphin.relay.batch.total.timer", "Batch Duration"),
		},
	},
	{
		ID:    "snapshotter",
		Title: "Snapshotter",
		Metrics: []Metric{
			counter("golphin.snapshotter.snapshot.checked.total.counter", "Snapshot Checks"),
			counter("golphin.snapshotter.snapshot.checked.failed.counter", "Failed Snapshot Checks"),
			counter("golphin.snapshotter.snapshot.taken.total.counter", "Snapshots Taken"),
			counter("golphin.snapshotter.snapshot.taken.failed.counter", "Failed Snapshot Takes"),
			timer("golphin.snapshotter.snapshot.checked.total.timer", "Snapshot Check Latency"),
			timer("golphin.snapshotter.snapshot.taken.total.timer", "Snapshot Take Latency"),
		},
	},
	{
		ID:    "projection",
		Title: "Projection",
		Metrics: []Metric{
			counter("golphin.projection.events.total.counter", "Applied Events"),
			counter("golphin.projection.failed.counter", "Failed Projections"),
			gauge("golphin.projection.lag.gauge", "Projection Lag"),
			gauge("golphin.projection.checkpoint.age.gauge", "Checkpoint Age"),
			timer("golphin.projection.batch.duration.timer", "Batch Duration"),
		},
	},
}

func counter(name, title string) Metric { return Metric{Name: name, Title: title, Kind: Counter} }
func timer(name, title string) Metric   { return Metric{Name: name, Title: title, Kind: Timer} }
func gauge(name, title string) Metric   { return Metric{Name: name, Title: title, Kind: Gauge} }

// GroupByID returns the group with the given id.
func GroupByID(id string) (MetricGroup, bool) {
	for _, g := range Groups {
		if g.ID == id {
			return g, true
		}
	}
	return MetricGroup{}, false
}

// GroupForPackage maps a golphin import path to its MetricGroup. The mapping is
// by path prefix (so subpackages like commandbus/autoconfigure resolve to their
// group); serialization/schemastore is matched before serialization.
func GroupForPackage(importPath string) (MetricGroup, bool) {
	const prefix = "github.com/gustavogitzel/golphin/"
	if !strings.HasPrefix(importPath, prefix) {
		return MetricGroup{}, false
	}
	rest := strings.TrimPrefix(importPath, prefix)

	ordered := []struct {
		seg   string
		group string
	}{
		{"serialization/schemastore", "schemastore"},
		{"serialization", "serialization"},
		{"commandbus", "commandbus"},
		{"eventbus", "eventbus"},
		{"querybus", "querybus"},
		{"snapshotbus", "snapshotbus"},
		{"eventstore", "eventstore"},
		{"snapshotstore", "snapshotstore"},
		{"mutex", "mutex"},
		{"messaging", "messaging"},
		{"relay", "relay"},
		{"snapshotter", "snapshotter"},
		{"projection", "projection"},
	}
	for _, m := range ordered {
		if rest == m.seg || strings.HasPrefix(rest, m.seg+"/") {
			g, ok := GroupByID(m.group)
			if !ok {
				continue
			}
			return g, true
		}
	}
	return MetricGroup{}, false
}

// GroupIDs returns the group ids of the given groups, sorted.
func GroupIDs(groups []MetricGroup) []string {
	out := make([]string, 0, len(groups))
	for _, g := range groups {
		out = append(out, g.ID)
	}
	sort.Strings(out)
	return out
}

// EntityLabels maps a group id to the metric label used for "by entity"
// aggregation (summary table, errors-by-entity, latency-by-entity). A group
// without an entry has no per-entity dimension (e.g. schemastore, relay).
var EntityLabels = map[string]string{
	"commandbus":    "command",
	"eventbus":      "aggregateType",
	"querybus":      "query",
	"snapshotbus":   "aggregateType",
	"eventstore":    "aggregateType",
	"snapshotstore": "aggregateType",
	"serialization": "provider",
	"mutex":         "resourceType",
	"messaging":     "endpoint",
	"snapshotter":   "aggregateType",
	"projection":    "subscription",
}

// Nouns maps a group id to the human noun used in widget titles ("Commands and
// Errors", "Events by Aggregate Type", ...).
var Nouns = map[string]string{
	"commandbus":    "Commands",
	"eventbus":      "Events",
	"querybus":      "Queries",
	"snapshotbus":   "Snapshots",
	"eventstore":    "Events",
	"snapshotstore": "Snapshots",
	"serialization": "Serializations",
	"schemastore":   "Schemas",
	"mutex":         "Locks",
	"messaging":     "Messages",
	"relay":         "Batches",
	"snapshotter":   "Snapshots",
	"projection":    "Events",
}

// EntityLabelFor returns the entity label of a group ("" when absent).
func EntityLabelFor(groupID string) string {
	return EntityLabels[groupID]
}

// NounFor returns the human noun of a group ("" when absent).
func NounFor(groupID string) string {
	return Nouns[groupID]
}
