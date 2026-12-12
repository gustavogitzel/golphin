#!/bin/bash
set -e

# Topics list (topic:partitions:replication). These match the endpoints declared
# in config.yaml (command-bus, event-bus, event-stream-bus, snapshot-bus).
TOPICS=(
  "order.commands:1:1"
  "order.events:1:1"
  "order.events.internalized:1:1"
  "order.event-streams:1:1"
  "order.snapshots:1:1"
  # DLQ topics (one per consuming deployment, matching the error-handlers
  # `publish` targets in config.yaml).
  "order-commands-worker-dlq:1:1"
  "order-events-worker-dlq:1:1"
  "order-event-streams-worker-dlq:1:1"
  "order-event-streams-internalizer-dlq:1:1"
  "order-event-streams-snapshot-dlq:1:1"
)

KAFKA_BOOTSTRAP="localhost:9092"
KAFKA_CMD="/opt/kafka/bin/kafka-topics.sh"

# Start the Kafka broker (KRaft) in the background, as the apache/kafka image
# entrypoint normally does.
/etc/kafka/docker/run &
KAFKA_PID=$!

# Wait for Kafka to be ready.
echo "Waiting for Kafka to start..."
MAX_RETRIES=60
RETRY_COUNT=0
until $KAFKA_CMD --bootstrap-server "$KAFKA_BOOTSTRAP" --list > /dev/null 2>&1; do
  RETRY_COUNT=$((RETRY_COUNT + 1))
  if [ $RETRY_COUNT -ge $MAX_RETRIES ]; then
    echo "Kafka not available after ${MAX_RETRIES}s. Giving up."
    exit 1
  fi
  sleep 1
done
echo "Kafka is ready"

# Create topics.
echo "Creating topics..."
for TOPIC_CONFIG in "${TOPICS[@]}"; do
  TOPIC_NAME=$(echo "$TOPIC_CONFIG" | cut -d':' -f1)
  PARTITIONS=$(echo "$TOPIC_CONFIG" | cut -d':' -f2)
  REPLICATION=$(echo "$TOPIC_CONFIG" | cut -d':' -f3)

  if $KAFKA_CMD --bootstrap-server "$KAFKA_BOOTSTRAP" --describe --topic "$TOPIC_NAME" > /dev/null 2>&1; then
    echo "Topic $TOPIC_NAME already exists"
  else
    $KAFKA_CMD --bootstrap-server "$KAFKA_BOOTSTRAP" --create --topic "$TOPIC_NAME" --partitions "$PARTITIONS" --replication-factor "$REPLICATION"
    echo "Created topic $TOPIC_NAME"
  fi
done

# Keep the broker process in the foreground.
wait $KAFKA_PID
