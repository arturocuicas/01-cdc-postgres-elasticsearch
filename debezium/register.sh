#!/bin/sh
# Registers (or updates) the Debezium connector through the Kafka Connect REST API and waits
# for the connector and its task to be RUNNING. Exits with an error if they fail or do not
# start in time, so "docker compose ps" shows connect-init as failed instead of "all good".
#
# PUT /connectors/<name>/config is idempotent: it creates the connector or updates it.
set -eu

CONNECT=${CONNECT_URL:-http://connect:8083}
NAME=${CONNECTOR_NAME:-products-postgres-source}
CONFIG=${CONNECTOR_CONFIG:-/debezium/postgres-connector.json}
TIMEOUT=${REGISTER_TIMEOUT:-90}

echo "Registering connector $NAME on $CONNECT ..."
curl -sS --fail-with-body -X PUT -H "Content-Type: application/json" \
  --data @"$CONFIG" "$CONNECT/connectors/$NAME/config" >/dev/null

echo "Waiting for $NAME to be RUNNING (max ${TIMEOUT}s) ..."
elapsed=0
while :; do
  status=$(curl -sS "$CONNECT/connectors/$NAME/status" || true)
  case "$status" in
    *'"state":"FAILED"'*)
      echo "ERROR: the connector or its task is FAILED:"
      echo "$status"
      exit 1 ;;
  esac
  # Connector RUNNING and at least one task RUNNING
  if echo "$status" | grep -q '"connector":{"state":"RUNNING"' &&
     echo "$status" | grep -q '"tasks":\[{[^]]*"state":"RUNNING"'; then
    echo "OK: $status"
    exit 0
  fi
  if [ "$elapsed" -ge "$TIMEOUT" ]; then
    echo "ERROR: $NAME did not reach RUNNING in ${TIMEOUT}s. Last status: $status"
    exit 1
  fi
  sleep 2
  elapsed=$((elapsed + 2))
done
