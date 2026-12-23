#!/usr/bin/env bash
# Starts ONLY Kafka (+ kafka-init) in a separate compose project, with no published ports and
# its own volume, and checks that the topics end up as the pipeline needs them.
# Removes everything at the end.
#
#   ./kafka/test.sh                    # everything (compaction takes ~1.5 min)
#   SKIP_COMPACTION=1 ./kafka/test.sh  # without the compaction test
set -euo pipefail
cd "$(dirname "$0")/.."

PROJECT=sd01-kafka-test
dc() { docker compose -p "$PROJECT" -f docker-compose.yml -f kafka/compose.test.yml "$@"; }
kexec() { dc exec -T kafka "$@"; }
BS=kafka:9092
TOPIC=cdc.public.products
ok() { echo "  ok - $*"; }
fail() { echo "  FAIL - $*"; exit 1; }

trap 'dc down -v --remove-orphans >/dev/null 2>&1 || true' EXIT

echo "==> Starting Kafka (project $PROJECT)"
dc up -d --wait kafka >/dev/null 2>&1

echo "==> Creating topics (kafka-init) twice: it must be idempotent"
dc run --rm kafka-init
dc run --rm kafka-init >/dev/null && ok "create-topics.sh can be run again"

echo "==> Checks"
describe() { kexec /opt/kafka/bin/kafka-configs.sh --bootstrap-server $BS --describe --entity-type topics --entity-name "$1"; }
for t in $TOPIC __debezium-heartbeat.cdc; do
  describe "$t" | grep -q "cleanup.policy=compact" && ok "$t exists and is compacted" || fail "$t is not compacted"
done
describe $TOPIC | grep -q "segment.ms=60000" && ok "$TOPIC: segment.ms=60000" || fail "segment.ms"
parts=$(kexec /opt/kafka/bin/kafka-topics.sh --bootstrap-server $BS --describe --topic $TOPIC | grep -c "Partition: ")
[ "$parts" = 1 ] && ok "$TOPIC has 1 partition" || fail "$TOPIC has $parts partitions"

# Auto-create disabled: producing to a missing topic fails and does not create it
if echo "x" | kexec /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server $BS --topic does.not.exist \
     --command-property max.block.ms=3000 >/dev/null 2>&1 \
   && kexec /opt/kafka/bin/kafka-topics.sh --bootstrap-server $BS --list | grep -qx does.not.exist; then
  fail "producing created a topic (auto-create is on)"
fi
kexec /opt/kafka/bin/kafka-topics.sh --bootstrap-server $BS --list | grep -qx does.not.exist \
  && fail "does.not.exist exists" || ok "auto.create.topics disabled: does.not.exist was not created"

produce() {  # "key|value" lines; a NULL value is a tombstone
  kexec /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server $BS --topic $TOPIC \
    --reader-property parse.key=true --reader-property 'key.separator=|' \
    --reader-property null.marker=NULL >/dev/null
}
consume_all() {
  kexec /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server $BS --topic $TOPIC \
    --from-beginning --timeout-ms 5000 --formatter-property print.key=true \
    --formatter-property 'key.separator=|' 2>/dev/null || true
}

if [[ -z "${SKIP_COMPACTION:-}" ]]; then
  echo "==> Compaction (waits for the segment to close and the cleaner to run)"
  printf '%s\n' '{"id":1}|v1' '{"id":1}|v2' '{"id":1}|v3' '{"id":2}|a' '{"id":2}|NULL' | produce
  before=$(consume_all | wc -l)
  sleep 65
  # A segment only "rolls" on a write after segment.ms: this message closes the previous one
  printf '%s\n' '{"id":3}|x' | produce
  for _ in $(seq 1 24); do
    out=$(consume_all)
    if [ "$(grep -c '^{"id":1}|' <<<"$out")" = 1 ]; then break; fi
    sleep 5
  done
  grep -c '^{"id":1}|' <<<"$out" | grep -qx 1 || { echo "$out"; fail "key id=1 was not compacted"; }
  grep -qx '{"id":1}|v3' <<<"$out" && ok "compaction: out of $before messages, id=1 keeps only the latest (v3)" \
    || fail "id=1 did not keep the latest value"
  grep -qx '{"id":2}|null' <<<"$out" && ok "id=2 keeps only its tombstone (removed after delete.retention.ms)" \
    || { echo "$out"; fail "tombstone for id=2"; }
fi

echo "All Kafka tests passed"
