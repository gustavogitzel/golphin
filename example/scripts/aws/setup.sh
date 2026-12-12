#!/bin/bash
# LocalStack ready hook: creates the AWS resources the example needs.
# The SQS queues carry the JSON (pay_order) and Protobuf (cancel_order)
# commands; the S3 buckets back the JSON/Protobuf secondary event stores.
#
# Idempotent: it tolerates re-runs (e.g. a LocalStack restart that kept its
# state) so the ready.d hook never fails on already-existing resources.
set -e

create_queue() {
  awslocal sqs create-queue --queue-name "$1" >/dev/null 2>&1 \
    || awslocal sqs get-queue-url --queue-name "$1" >/dev/null
}

create_bucket() {
  awslocal s3api create-bucket --bucket "$1" >/dev/null 2>&1 || true
}

create_queue order-commands-json
create_queue order-commands-protobuf
# DLQ queues (matching the error-handlers `publish` targets in config.yaml).
create_queue order-commands-json-worker-dlq
create_queue order-commands-protobuf-worker-dlq
create_bucket golphin-order-event-stream
create_bucket golphin-order-event-stream-protobuf

