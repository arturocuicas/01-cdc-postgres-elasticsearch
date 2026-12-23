#!/usr/bin/env bash
# Sink tests: unit tests (nothing needed) + integration against a real Kafka.
# Starts ONLY Kafka (+ kafka-init for the topics) in a separate compose project with its own
# volume, and removes it at the end. Elasticsearch is mocked with wiremock.
# Uses host port 29092 (Kafka's EXTERNAL listener): the main stack must not be running.
set -euo pipefail
cd "$(dirname "$0")/.."

PROJECT=sd01-sink-test
dc() { docker compose -p "$PROJECT" "$@"; }
trap 'dc down -v --remove-orphans >/dev/null 2>&1 || true' EXIT

echo "==> Unit tests"
(cd sink && cargo test -q)

echo "==> Starting Kafka (project $PROJECT)"
dc up -d --wait kafka >/dev/null 2>&1
dc run --rm kafka-init

echo "==> Kafka integration test (cargo test --test kafka_it -- --ignored)"
(cd sink && KAFKA_BOOTSTRAP=localhost:29092 cargo test -q --test kafka_it -- --ignored)
