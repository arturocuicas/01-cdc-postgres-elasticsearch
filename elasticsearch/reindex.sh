#!/usr/bin/env bash
# Rebuilds the index with the template's current mapping, without interrupting searches.
#
# When: you changed products-template.json (e.g. a new field) and the current index still has
# the old mapping (the mapping of an existing index cannot be changed).
#
#   1. Stop the sink: writes wait in Kafka (reads keep working)
#   2. Create products-v<N+1> (it gets the new template)
#   3. _reindex: copy the documents from the current index to the new one
#   4. Switch the "products" alias to the new index in ONE atomic operation
#   5. Delete the old index and start the sink again; it resumes from its offset
#
# Usage (with the stack running):  ./elasticsearch/reindex.sh
set -euo pipefail
cd "$(dirname "$0")/.."

ES=${ES_URL:-http://localhost:9200}
ALIAS=products
JSON='Content-Type: application/json'
step() { printf '\n==> %s\n' "$*"; }
sink() { [[ -n "${SKIP_SINK:-}" ]] || docker compose "$1" es-sink; }

old=$(curl -sf "$ES/_cat/aliases/$ALIAS?h=index" | tr -d '[:space:]')
[[ -n "$old" ]] || { echo "ERROR: alias '$ALIAS' does not exist (did es-init run?)"; exit 1; }
n=${old##*-v}
[[ "$n" =~ ^[0-9]+$ ]] || { echo "ERROR: '$old' does not follow the $ALIAS-v<N> pattern"; exit 1; }
new="$ALIAS-v$((n + 1))"
echo "Current index: $old  ->  new: $new"

step "1/5 Apply the template and stop the sink"
ES_URL=$ES sh elasticsearch/init.sh >/dev/null
sink stop

restore() { echo "ERROR: aborting; deleting $new and restarting the sink"; curl -s -X DELETE "$ES/$new" >/dev/null; sink start; }
trap restore ERR

step "2/5 Create $new with the template mapping"
curl -sS --fail-with-body -X PUT "$ES/$new" >/dev/null

step "3/5 Copy the documents ($old -> $new)"
result=$(curl -sS --fail-with-body -X POST "$ES/_reindex?wait_for_completion=true&refresh=true" -H "$JSON" \
  -d "{\"source\": {\"index\": \"$old\"}, \"dest\": {\"index\": \"$new\"}}")
echo "$result"
grep -q '"failures":\[\]' <<<"$result" || { echo "ERROR: the reindex had failures"; false; }

step "4/5 Switch the alias atomically"
curl -sS --fail-with-body -X POST "$ES/_aliases" -H "$JSON" -d "{\"actions\": [
  {\"remove\": {\"index\": \"$old\", \"alias\": \"$ALIAS\"}},
  {\"add\": {\"index\": \"$new\", \"alias\": \"$ALIAS\", \"is_write_index\": true}}
]}" >/dev/null
trap - ERR

step "5/5 Delete $old and restart the sink"
curl -sS --fail-with-body -X DELETE "$ES/$old" >/dev/null
sink start
echo
echo "Done: $ALIAS -> $new"
