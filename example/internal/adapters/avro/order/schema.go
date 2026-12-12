// Package order is the Avro adapter of the Order bounded context: schemas and
// the converter registry.// one schema per event, plus a single event stream schema that unions all the
// Order events (with a different compatibility mode).
package order

// OrderCreatedSchema is the Avro schema of OrderCreated.
const OrderCreatedSchema = `{
	"type": "record",
	"name": "OrderCreated",
	"fields": [
		{"name": "orderId", "type": "string"},
		{"name": "eventId", "type": "string"},
		{"name": "occurredOn", "type": "long"},
		{"name": "customerId", "type": "string"},
		{"name": "amount", "type": "int"},
		{"name": "metadata", "type": {"type": "map", "values": "string"}, "default": {}}
	]
}`

// OrderPaidSchema is the Avro schema of OrderPaid.
const OrderPaidSchema = `{
	"type": "record",
	"name": "OrderPaid",
	"fields": [
		{"name": "orderId", "type": "string"},
		{"name": "eventId", "type": "string"},
		{"name": "occurredOn", "type": "long"},
		{"name": "customerId", "type": "string"},
		{"name": "metadata", "type": {"type": "map", "values": "string"}, "default": {}}
	]
}`

// OrderCancelledSchema is the Avro schema of OrderCancelled.
const OrderCancelledSchema = `{
	"type": "record",
	"name": "OrderCancelled",
	"fields": [
		{"name": "orderId", "type": "string"},
		{"name": "eventId", "type": "string"},
		{"name": "occurredOn", "type": "long"},
		{"name": "customerId", "type": "string"},
		{"name": "metadata", "type": {"type": "map", "values": "string"}, "default": {}}
	]
}`

// OrderEventStreamSchema is the Avro schema of the Order event stream: an array
// whose items are a union of every Order event.
const OrderEventStreamSchema = `{
	"type": "array",
	"items": ["OrderCreated", "OrderPaid", "OrderCancelled"]
}`

// OrderSchema is the Avro schema of the Order aggregate root (snapshot).
const OrderSchema = `{
	"type": "record",
	"name": "Order",
	"fields": [
		{"name": "orderId", "type": "string"},
		{"name": "customerId", "type": "string"},
		{"name": "status", "type": "string"},
		{"name": "amount", "type": "int"}
	]
}`

// CreateOrderCommandSchema is the Avro schema of CreateOrderCommand.
const CreateOrderCommandSchema = `{
	"type": "record",
	"name": "CreateOrderCommand",
	"fields": [
		{"name": "orderId", "type": "string"},
		{"name": "commandId", "type": "string"},
		{"name": "createdOn", "type": "long"},
		{"name": "customerId", "type": "string"},
		{"name": "amount", "type": "int"}
	]
}`

// PayOrderCommandSchema is the Avro schema of PayOrderCommand.
const PayOrderCommandSchema = `{
	"type": "record",
	"name": "PayOrderCommand",
	"fields": [
		{"name": "orderId", "type": "string"},
		{"name": "commandId", "type": "string"},
		{"name": "createdOn", "type": "long"}
	]
}`
