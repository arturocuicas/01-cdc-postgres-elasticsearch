#!/usr/bin/env bash
# Starts ONLY Elasticsearch (+ es-init) in a separate compose project (port 19200, its own
# volume) and checks the template, the alias, the strict mapping, the API's real search, the
# sink's real writes and the zero-downtime reindex. Removes everything at the end.
set -euo pipefail
cd "$(dirname "$0")/.."

PROJECT=sd01-es-test
ES=http://localhost:19200
dc() { docker compose -p "$PROJECT" -f docker-compose.yml -f elasticsearch/compose.test.yml "$@"; }
ok() { echo "  ok - $*"; }
fail() { echo "  FAIL - $*"; exit 1; }
json() { python3 -c "import json,sys; d=json.load(sys.stdin); print($1)"; }
trap 'dc down -v --remove-orphans >/dev/null 2>&1 || true' EXIT

echo "==> Starting Elasticsearch (project $PROJECT)"
dc up -d --wait elasticsearch >/dev/null 2>&1
echo "  version $(curl -s $ES | json 'd["version"]["number"]')"

echo "==> es-init twice: it must be idempotent"
dc run --rm es-init
dc run --rm es-init >/dev/null && ok "init.sh can be run again"

echo "==> Checks"
[ "$(curl -s -o /dev/null -w '%{http_code}' $ES/_index_template/products)" = 200 ] && ok "index template 'products'" || fail "template"
idx=$(curl -s "$ES/_cat/aliases/products?h=index" | tr -d '[:space:]')
[ "$idx" = products-v1 ] && ok "alias products -> products-v1" || fail "alias -> '$idx'"
health=$(curl -s "$ES/_cluster/health/products-v1" | json 'd["status"]')
[ "$health" = green ] && ok "index is green (0 replicas)" || fail "health $health"

code=$(curl -s -o /dev/null -w '%{http_code}' -X PUT "$ES/products/_doc/1" -H 'Content-Type: application/json' -d '{"id":1,"stock":3}')
[ "$code" = 400 ] && ok "strict mapping: unknown field rejected (400)" || fail "strict -> $code"
code=$(curl -s -o /dev/null -w '%{http_code}' -X PUT "$ES/other/_doc/1" -H 'Content-Type: application/json' -d '{"a":1}')
[ "$code" = 404 ] && ok "action.auto_create_index=false: no implicit indices (404)" || fail "auto-create -> $code"
analyze() { curl -s "$ES/products/_analyze" -H 'Content-Type: application/json' \
  -d "{\"analyzer\":\"en_text\",\"text\":\"$1\"}" | json '" ".join(t["token"] for t in d["tokens"])'; }
a1=$(analyze "Wireless keyboard café"); a2=$(analyze "WIRELESS KEYBOARDS CAFE")
[ "$a1" = "$a2" ] && ok "analyzer: case, plurals and accents give the same tokens ('$a1')" \
  || fail "analyzer: '$a1' != '$a2'"

echo "==> API search against a real ES (cargo)"
(cd api && ES_URL=$ES cargo test -q --test es -- --ignored 2>&1 | grep -E "test result|panicked|FAILED")

echo "==> Sink writes against a real ES (cargo)"
(cd sink && ES_URL=$ES cargo test -q --test es_it -- --ignored 2>&1 | grep -E "test result|panicked|FAILED")

echo "==> Zero-downtime reindex (reindex.sh)"
curl -s -X PUT "$ES/products/_doc/1?refresh=true" -H 'Content-Type: application/json' \
  -d '{"id":1,"name":"Mechanical keyboard","description":"x","price":1}' >/dev/null
ES_URL=$ES SKIP_SINK=1 ./elasticsearch/reindex.sh >/dev/null
idx=$(curl -s "$ES/_cat/aliases/products?h=index" | tr -d '[:space:]')
[ "$idx" = products-v2 ] && ok "alias moved to products-v2" || fail "alias -> '$idx'"
[ "$(curl -s -o /dev/null -w '%{http_code}' $ES/products-v1)" = 404 ] && ok "products-v1 deleted" || fail "v1 still exists"
name=$(curl -s "$ES/products/_doc/1" | json 'd["_source"]["name"]')
[ "$name" = "Mechanical keyboard" ] && ok "documents were copied" || fail "doc: $name"
hits=$(curl -s "$ES/products/_search?q=name:mech*" | json 'd["hits"]["total"]["value"]')
[ "$hits" = 1 ] && ok "searches still work through the alias" || fail "hits $hits"

echo "All Elasticsearch tests passed"
