#!/usr/bin/env bash
# GeoStream Kafka topic setup script.
#
# Creates all required topics with production-grade settings.
# Idempotent: safe to re-run; existing topics are left unchanged.
#
# Required environment variables:
#   KAFKA_BOOTSTRAP_SERVERS  — e.g. kafka:9092
#
# Usage:
#   KAFKA_BOOTSTRAP_SERVERS=localhost:9092 ./scripts/setup_topics.sh

set -euo pipefail

BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVERS:-kafka:9092}"
REPLICATION_FACTOR="${REPLICATION_FACTOR:-1}"

echo "[$(date -u +%Y-%m-%dT%H:%M:%SZ)] Creating Kafka topics on ${BOOTSTRAP}"

create_topic() {
  local name="$1"
  local partitions="$2"
  local retention_ms="$3"

  kafka-topics.sh \
    --bootstrap-server "${BOOTSTRAP}" \
    --create \
    --if-not-exists \
    --topic "${name}" \
    --partitions "${partitions}" \
    --replication-factor "${REPLICATION_FACTOR}" \
    --config retention.ms="${retention_ms}" \
    --config compression.type=lz4 \
    && echo "  ✓ ${name} (${partitions} partitions, retention ${retention_ms}ms)"
}

# retention: 7 days = 604800000ms
SEVEN_DAYS=604800000
# retention: 24 hours = 86400000ms
ONE_DAY=86400000
# retention: 30 days = 2592000000ms
THIRTY_DAYS=2592000000

create_topic "location-events"    12 "${SEVEN_DAYS}"
create_topic "geofence-events"    6  "${SEVEN_DAYS}"
create_topic "analytics-events"   6  "${ONE_DAY}"
create_topic "ws-notifications"   4  "${ONE_DAY}"
create_topic "replay-events"      4  "${THIRTY_DAYS}"
create_topic "dead-letter-events" 2  "${THIRTY_DAYS}"

echo "[$(date -u +%Y-%m-%dT%H:%M:%SZ)] All topics created successfully"
