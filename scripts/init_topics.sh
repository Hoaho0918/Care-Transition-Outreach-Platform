#!/usr/bin/env bash
set -e

echo "Initializing Redpanda topics..."

# Define topics to create
TOPICS=("hie.adt.v1" "claims.v1" "enrollment.v1" "outreach.v1" "dlq.v1")

for TOPIC in "${TOPICS[@]}"; do
  docker exec -it redpanda rpk topic create "$TOPIC" \
    --partitions 4 \
    --topic-config retention.ms=1209600000 \
    --topic-config cleanup.policy=delete
  echo "Created topic: $TOPIC"
done

echo "Topics successfully initialized."