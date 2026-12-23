#!/usr/bin/env bash
# Re-syncs Elasticsearch from scratch with a fresh snapshot of Postgres.
#
# When: the replication slot was invalidated (wal_status = 'lost', see max_slot_wal_keep_size
# in postgres/postgresql.conf) and Debezium can no longer resume from its last position.
# The changes made in the meantime are lost to CDC: there is no way to recover them from the
# WAL. Fix: read the whole table again (snapshot) and rebuild the index.
#
# Why the index is recreated too: a snapshot only emits the rows that EXIST. If a row was
# deleted during the gap, its DELETE was lost and the document would stay in Elasticsearch
# as a "ghost" forever.
#
# Usage (with the stack running):  ./debezium/resync.sh
set -euo pipefail
cd "$(dirname "$0")/.."

CONNECT=${CONNECT_URL:-http://localhost:8083}
ES=${ES_URL:-http://localhost:9200}
NAME=products-postgres-source
SLOT=debezium_products
TOPIC=cdc.public.products
GROUP=es-sink

step() { printf '\n==> %s\n' "$*"; }

wait_connector_state() {
  for _ in $(seq 1 30); do
    curl -sS "$CONNECT/connectors/$NAME/status" | grep -q "\"connector\":{\"state\":\"$1\"" && return 0
    sleep 1
  done
  echo "ERROR: the connector did not reach state $1"; exit 1
}

step "1/6 Stop the connector (its offsets can only be deleted while it is STOPPED)"
curl -sS --fail-with-body -X PUT "$CONNECT/connectors/$NAME/stop" >/dev/null
wait_connector_state STOPPED

step "2/6 Stop the sink"
docker compose stop es-sink

step "3/6 Drop the invalidated slot (Debezium creates a new one on start)"
docker compose exec -T postgres psql -X -q -U debezium -d catalog -v ON_ERROR_STOP=1 \
  -c "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '$SLOT';"

step "4/6 Delete the connector offsets: without offsets, snapshot.mode=initial takes a full snapshot"
curl -sS --fail-with-body -X DELETE "$CONNECT/connectors/$NAME/offsets"
echo

step "5/6 Recreate the empty index and skip the old events in the topic (the snapshot replaces them)"
# "products" is an alias: delete the concrete index it points to; es-init creates a new one
old_index=$(curl -s "$ES/_cat/aliases/products?h=index" | tr -d '[:space:]')
if [ -n "$old_index" ]; then curl -sS --fail-with-body -X DELETE "$ES/$old_index" >/dev/null; fi
docker compose run --rm es-init
# The group must be empty; retry if Kafka has not yet noticed that the sink left
for i in $(seq 1 10); do
  if docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 \
       --group "$GROUP" --reset-offsets --to-latest --topic "$TOPIC" --execute >/dev/null 2>&1; then
    echo "offsets of $GROUP moved to the end of $TOPIC"; break
  fi
  [ "$i" = 10 ] && { echo "ERROR: could not move the offsets of $GROUP"; exit 1; }
  sleep 3
done

step "6/6 Start the sink and resume the connector (fresh snapshot)"
docker compose start es-sink
curl -sS --fail-with-body -X PUT "$CONNECT/connectors/$NAME/resume" >/dev/null
wait_connector_state RUNNING

echo
echo "Done. Snapshot events (op = r) are rebuilding the index:"
echo "  docker compose logs -f es-sink"
