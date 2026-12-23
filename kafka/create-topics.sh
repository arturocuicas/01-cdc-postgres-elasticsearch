#!/bin/bash
# Creates the pipeline's topics with explicit configuration. Run by the one-shot "kafka-init"
# container before Debezium and the sink start.
#
# The broker has auto.create.topics.enable=false: a misspelled topic in a producer or consumer
# fails instead of silently creating an empty topic with the default configuration.
#
# Idempotent: creates the topic if it does not exist and (re)applies its configuration if it
# does, so changing a value here and running "docker compose up" again updates it.
# (Kafka Connect's internal topics, _connect_*, are created by Connect with its own config.)
set -euo pipefail

BOOTSTRAP=${BOOTSTRAP:-kafka:9092}
BIN=/opt/kafka/bin

# topic <name> <partitions> <config1,config2,...>
topic() {
  local name=$1 partitions=$2 config=$3
  "$BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
    --topic "$name" --partitions "$partitions" --replication-factor 1 >/dev/null
  "$BIN/kafka-configs.sh" --bootstrap-server "$BOOTSTRAP" --alter \
    --entity-type topics --entity-name "$name" --add-config "$config" >/dev/null
  echo "  $name  (partitions=$partitions)  $config"
}

echo "Creating topics on $BOOTSTRAP ..."

# CDC events for products (produced by Debezium, consumed by es-sink).
#
# - 1 partition: order matters per row (the key is the id). With several partitions Kafka
#   would still keep per-key order, but the "offset" shown in the front would no longer be unique.
# - cleanup.policy=compact: instead of deleting by age (7 days by default), Kafka ALWAYS keeps
#   the latest event for each key. The topic thus holds a full copy of the table's current
#   state, and rebuilding Elasticsearch from the beginning works even months later. A DELETE
#   leaves a tombstone (null value) that removes the key entirely after delete.retention.ms.
# - segment.ms / min.cleanable.dirty.ratio: compaction only works on closed segments. With the
#   defaults (7 days / 0.5) it would never show up in a demo; here a segment closes every
#   minute. In production keep the defaults or similar values.
topic cdc.public.products 1 \
  "cleanup.policy=compact,segment.ms=60000,min.cleanable.dirty.ratio=0.1,delete.retention.ms=300000"

# The sink's DLQ: events that could not be applied to Elasticsearch, with the reason in the
# headers (dlq.reason, dlq.attempts, dlq.source.*). NOT compacted: every failure matters, not
# just the latest per key. Kept for 30 days for investigation.
topic cdc.public.products.dlq 1 \
  "cleanup.policy=delete,retention.ms=2592000000"

# Debezium heartbeats (heartbeat.interval.ms): only the latest one matters.
topic __debezium-heartbeat.cdc 1 \
  "cleanup.policy=compact,segment.ms=3600000"

echo "Topics ready."
