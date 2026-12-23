#!/bin/sh
# Prepares Elasticsearch for the pipeline. Run by the one-shot "es-init" container (and by
# debezium/resync.sh). Idempotent.
#
# 1. Index template "products" (products-template.json): settings, analyzer and mapping for
#    every products-* index. Always (re)applied: change it and run "docker compose up" to
#    update it for NEW indices (existing ones keep their mapping: see reindex.sh).
# 2. If the "products" alias does not exist, creates products-v1 and points the alias at it.
#
# The API and the sink always use the alias, never the concrete index. That way the index can
# be rebuilt with a different mapping and the alias switched atomically, without breaking reads.
set -eu

ES=${ES_URL:-http://elasticsearch:9200}
ALIAS=${ES_ALIAS:-products}
DIR=$(dirname "$0")

status() { curl -s -o /dev/null -w '%{http_code}' "$@"; }

echo "Applying index template '$ALIAS' on $ES ..."
curl -sS --fail-with-body -X PUT "$ES/_index_template/$ALIAS" \
  -H 'Content-Type: application/json' --data @"$DIR/products-template.json" >/dev/null

if [ "$(status "$ES/_alias/$ALIAS")" = 200 ]; then
  echo "Alias '$ALIAS' already exists: $(curl -s "$ES/_cat/aliases/$ALIAS?h=alias,index")"
else
  echo "Creating ${ALIAS}-v1 with alias '$ALIAS' ..."
  curl -sS --fail-with-body -X PUT "$ES/${ALIAS}-v1" -H 'Content-Type: application/json' \
    -d "{\"aliases\": {\"$ALIAS\": {\"is_write_index\": true}}}" >/dev/null
fi
echo "Elasticsearch ready."
