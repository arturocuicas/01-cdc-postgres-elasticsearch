# 01 · CDC: Postgres → Debezium → Kafka → Elasticsearch

A teaching sub-project for System Design. The API writes **only to Postgres**, and the data
reaches **Elasticsearch** without the API doing anything else, thanks to
**Change Data Capture (CDC)**.

```
             writes / reads                    WAL (logical replication)
  Front ──► API ◄──────────► Postgres ───────────────────────► Debezium
   :3030   :8000               :5432                            (Kafka Connect :8083)
              ▲                                                    │ JSON events
              │ search                                             ▼
              └──────────── Elasticsearch ◄──── es-sink ◄──── Kafka  (topic cdc.public.products)
                               :9200           (consumer)       :29092
```

## What problem does it solve?

You want full-text search (Elasticsearch), but your source of truth is a relational database
(Postgres). The naive option is a **dual write**: the API writes to Postgres *and* to
Elasticsearch. That fails badly: if the second write fails, or two requests interleave, the
two stores end up different forever.

With CDC the API makes **a single write**. Debezium reads the **WAL** (Postgres' transaction
log), turns each committed change into an event and publishes it to Kafka. A consumer applies
those events to Elasticsearch, in order. Elasticsearch becomes a **materialized view** of
Postgres, with **eventual consistency**.

## Components

| Service | What it does | Port |
|---|---|---|
| `postgres` | Postgres 18, the source of truth. Logical replication enabled and least-privilege roles (see [Postgres](#postgres)). | 5432 |
| `kafka` | Kafka 4.3 in KRaft mode (no ZooKeeper), persistent data (see [Kafka](#kafka)). | 29092 |
| `kafka-init` | One-shot container that creates the topics with their configuration (`kafka/create-topics.sh`). | – |
| `connect` | Kafka Connect with Debezium 3.7 for Postgres (see [Debezium](#debezium)). | 8083 |
| `connect-init` | One-shot container that registers the connector and waits for it to be `RUNNING` (fails otherwise). | – |
| `elasticsearch` | Elasticsearch 9.5. Alias `products` → versioned index `products-vN` (see [Elasticsearch](#elasticsearch)). | 9200 |
| `es-init` | One-shot container that applies the index template and creates `products-v1` with the alias. | – |
| `es-sink` | Rust consumer: applies the events to Elasticsearch in batches, with retries and a DLQ (see [Sink](#sink)). | – |
| `api` | Rust (axum + sqlx). CRUD on Postgres and search on Elasticsearch (see [API](#api)). | 8000 |
| `front` | React + TypeScript (Vite) served by nginx, which forwards `/api` to the API (see [Front](#front)). | 3030 |
| `kafka-ui` | UI to browse topics, messages, consumer groups and the connector. | 8080 |

## Getting started

Requirements: Docker with Compose v2 and about 4 GB of free RAM (the whole stack uses ~2 GB).

```bash
docker compose up -d --build --wait   # ≈ 2 min the first time (builds the images)
```

Then open:

- Front: http://localhost:3030
- Kafka UI: http://localhost:8080
- API: http://localhost:8000/api/products · http://localhost:8000/api/search?q=keyboard
- Elasticsearch: http://localhost:9200/products/_search?pretty

To stop: `docker compose down` (add `-v` to delete the data and start from scratch).

All ports are published on **`127.0.0.1` only**: Elasticsearch has no authentication and
the passwords are demo ones, so nothing is reachable from the network. The credentials have
defaults; to change them, `cp .env.example .env` and edit it.

> The `postgres/initdb/` scripts (which also create the users) only run when the Postgres
> volume is empty. After changing them or the credentials, run `docker compose down -v`.

## Front

A single screen, with everything visible at once to watch the changes "travel" from one
panel to another:

- **Add product** (top): an `INSERT` into Postgres.
- **Postgres** (left): list, edit (`UPDATE`) and delete (`DELETE`) on the source of truth.
- **Elasticsearch** (right): full-text search. It refreshes every 2 s and shows the last
  CDC operation applied, the Kafka offset and the **lag** (how long the change took from
  the Postgres commit until it was indexed). Freshly arrived documents are highlighted for a
  few seconds.

It is a React + TypeScript SPA (Vite) that uses **TanStack Query** for the requests and
their state (loading, errors, caching, invalidation after each write and polling of the
Elasticsearch panel). In the image, `nginx-unprivileged` serves the build and forwards `/api`.

```bash
cd front
npm install
npm run dev        # http://localhost:5173 (forwards /api to the compose API on :8000)
npm test           # unit tests (Vitest + Testing Library)
npm run build      # typecheck + production build
```

The tests do not need the backend: **MSW** intercepts `fetch` and returns mocked API
responses (`src/test/server.ts`). Any request without a mock fails the test.

## API

Rust: **axum** (HTTP), **sqlx** (Postgres, with a connection pool) and **reqwest**
(Elasticsearch). Postgres and Elasticsearch sit behind two traits (`ProductRepo` and
`SearchIndex`), so the handlers are tested with in-memory fakes.

| Method | Path | What it does |
|---|---|---|
| `GET` | `/api/products` | List from Postgres |
| `POST` | `/api/products` | `INSERT` (201) |
| `PUT` | `/api/products/{id}` | `UPDATE` (404 if missing) |
| `DELETE` | `/api/products/{id}` | `DELETE` (204) |
| `GET` | `/api/search?q=` | Elasticsearch search: as you type, typo tolerant, ignores case, accents and plurals |
| `GET` | `/api/health` | Liveness |

Errors use the `{"detail": ...}` format popularized by FastAPI: validation → 422 with the
list of fields, missing resource → 404, Postgres or Elasticsearch down → 503. The API also
validates the input, but the table's `CHECK` constraints have the last word (they also
become a 422).

The image is distroless (no shell or curl), so the Docker healthcheck runs the binary itself:
`sd01-api healthcheck` queries `/api/health` and exits with 0 or 1.

```bash
cd api
cargo test                     # unit + handlers + ES client (wiremock), no Docker
cargo run                      # API on :8000 against Postgres/ES on localhost

# against real services (./postgres/test.sh and ./elasticsearch/test.sh run them)
DATABASE_URL=postgresql://app:app@localhost:5432/catalog cargo test --test pg -- --ignored
ES_URL=http://localhost:9200 cargo test --test es -- --ignored
```

## Postgres

Configuration in `postgres/postgresql.conf` and startup scripts in `postgres/initdb/`, which
run in order:

| Script | What it does |
|---|---|
| `01-roles.sh` | Creates `app` (the API: only CRUD on `products`) and `debezium` (`REPLICATION` + `SELECT` for the snapshot). Neither is a superuser. |
| `02-schema.sql` | `products` table with `CHECK`s (price ≥ 0, non-blank name), `GENERATED ALWAYS AS IDENTITY` id, a trigger that maintains `updated_at`, and `REPLICA IDENTITY FULL`. |
| `03-cdc.sql` | `cdc_products` publication (the one Debezium reads), the `debezium_heartbeat` table and the `cdc_slot_status` view. |
| `04-seed.sql` | 3 sample products. |

- **`wal_level = logical`** so Debezium can decode the WAL row by row.
- **`max_slot_wal_keep_size = 256MB`.** A slot nobody consumes forces Postgres to keep all
  the WAL since then; with this cap Postgres invalidates the slot instead of filling the
  disk (see [step 6](#6-the-slot-that-fills-the-disk-and-the-cap-that-prevents-it)).
- **Least privilege.** If the Debezium credentials leak, they only allow reading `products`
  and the WAL. That is why the publication is created in SQL instead of being autocreated by
  Debezium: creating it requires owning the table.
- **`updated_at` via trigger.** Correct whoever writes (the API, `psql`...).
- **`REPLICA IDENTITY FULL` has a cost:** every `UPDATE`/`DELETE` writes the whole old row
  to the WAL. The sink only needs `before.id`; it is used here so the full `before` can be
  seen in the events. In production `DEFAULT` is the usual choice.

## Debezium

Debezium 3.7 (`quay.io/debezium/connect`, Kafka Connect 4.3) with Postgres' built-in
`pgoutput` plugin. Configuration in `debezium/postgres-connector.json`:

| Property | Why |
|---|---|
| `database.user: debezium` | A role with `REPLICATION` + `SELECT`, not a superuser (see [Postgres](#postgres)). |
| `database.password: ${env:DEBEZIUM_DB_PASSWORD}` | Kafka Connect's `EnvVarConfigProvider`: the password is not in the JSON, the `_connect_configs` topic or the REST API. |
| `publication.name` + `autocreate.mode: disabled` | Uses the publication created in `03-cdc.sql` (creating it requires owning the table). |
| `poll.interval.ms: 100` | How often the task hands the changes it read to Kafka. The default, 500 ms, was most of the commit → Elasticsearch latency (now ≈ 0.2–0.3 s). |
| `heartbeat.interval.ms` + `heartbeat.action.query` | Every 10 s it writes to `debezium_heartbeat` (which is in the publication) so the slot advances even if `products` does not change and Postgres does not pile up WAL. |
| `snapshot.mode: initial` | Full snapshot only the first time (no offsets). `resync.sh` relies on that. |
| `decimal.handling.mode: double` | `NUMERIC` arrives as a number, not as base64-encoded bytes. |
| `tombstones.on.delete: true` | After each delete, a message with a `null` value: with the compacted topic, that is what eventually removes the key. |

In the compose file, `OFFSET_FLUSH_INTERVAL_MS=5000`: Connect stores its position every 5 s
(60 s by default), so fewer events are reprocessed after a restart.

`debezium/register.sh` (run by `connect-init`) registers the connector with an idempotent
`PUT` and fails if it does not reach `RUNNING`. `debezium/resync.sh` rebuilds everything
from a fresh snapshot (see [step 6](#6-the-slot-that-fills-the-disk-and-the-cap-that-prevents-it)).

## Kafka

A single Kafka 4.3 broker in KRaft mode (no ZooKeeper).

- **Explicit topics.** `auto.create.topics.enable=false`. The topics are created by
  `kafka/create-topics.sh` (the `kafka-init` service) before Debezium and the sink start.
  A misspelled name is an error instead of an empty topic with the default configuration.
- **`cdc.public.products` is compacted** (`cleanup.policy=compact`). Instead of deleting by
  age (7 days by default), Kafka keeps the latest event of each key. The topic is a copy of
  the table's current state: rebuilding Elasticsearch always works, not only within the
  retention period. Deletes leave a tombstone that removes the key after
  `delete.retention.ms` (5 min).
  - `segment.ms=60000` and `min.cleanable.dirty.ratio=0.1` are **demo values** so compaction
    shows up within a minute. Production uses much larger values.
- **1 partition.** Order only matters per row and Kafka guarantees it per key, so more
  partitions would work; with one, the offset shown in the front is unique.
- **Persistent data.** A `kafkadata` volume and a fixed `CLUSTER_ID` (the image stores data
  in `/tmp` by default, so `docker compose down` would delete the topics and the offsets).
- **Limited heap.** Kafka at 512 MB and Connect at 768 MB (1 GB and up to 2 GB by default).

## Sink

A Rust consumer (`rdkafka` + `reqwest`) that applies the events to Elasticsearch.

```text
Kafka ─► batch (500 msgs or 100 ms) ─► decode ─► dedupe by id ─► _bulk ─► DLQ ─► commit
```

- **Batches and the Bulk API.** A single `_bulk` request per batch instead of one per event.
  Before writing, only the **last event of each row** is kept (the earlier ones do not change
  the final result): after a pause with many edits piled up, this saves writes.
- **Commit per batch**, only once every message is in Elasticsearch or in the DLQ
  (at-least-once; reprocessing is harmless because `_id` = the Postgres id).
- **Kafka 4 group protocol** (`group.protocol=consumer`, KIP-848): incremental rebalances
  coordinated by the broker, much faster than with the classic protocol.
- **It does not define the index**: it waits for the `products` alias to exist (`es-init`
  creates it). If the index disappears while it writes (e.g. during a resync), it treats it
  as ES being unavailable and retries, without sending anything to the DLQ.

**Error policy** (`sink/src/processor.rs`), with exponential backoff and jitter
(200 ms → 400 ms → … → 10 s):

| Failure | What it does |
|---|---|
| Message that cannot be decoded (broken JSON, no id...) | Straight to the DLQ |
| Document permanently rejected by ES (400: mapping...) | Straight to the DLQ |
| Document with a transient error (429, 5xx) | Retries only that document, up to 5 attempts; then DLQ |
| ES down or the whole `_bulk` with 5xx/429 | Retries **without limit**: not the messages' fault, they wait in Kafka |
| The DLQ does not respond | Retries without limit: the offset cannot be committed until it is stored |

**DLQ** (`cdc.public.products.dlq`): the original message (same key and value) plus the
headers `dlq.reason`, `dlq.attempts`, `dlq.source.topic`, `dlq.source.partition` and
`dlq.source.offset`. Kept for 30 days.

There are no "retry topics" (`retry-5s`, `retry-1m`...): in CDC per-row order matters, and an
old event retried later could overwrite a newer one for the same row in ES.

## Elasticsearch

Elasticsearch 9.5, single node. The index definition lives in `elasticsearch/` and is
applied by the `es-init` container (`init.sh`, idempotent):

- **Index template** `products-template.json` for `products-*`: settings, analyzer and
  mapping. The single source of truth for the index.
- **Alias + versioned index.** The API and the sink always use the `products` alias, which
  points to `products-v1`. A mapping cannot be changed on an existing index; with the alias,
  `reindex.sh` creates `products-v2`, copies the documents and switches the alias atomically:
  searches are never interrupted.
- **Strict mapping** (`dynamic: strict`): an unknown field is an error (it goes to the DLQ)
  instead of being added with a guessed type.
- **Search.** The `en_text` analyzer (lowercase, `asciifolding`, `light_english` stemmer) and
  `name` as `search_as_you_type`. The API combines prefix search with typo tolerance:

  | You type | Finds | Because of |
  |---|---|---|
  | `mech`, `wire mou` | Mechanical keyboard, Wireless mouse | search as you type |
  | `keyboards`, `switch` | Mechanical keyboard | plurals (also in the description) |
  | `monitr` | Monitor 27" | typos |
  | `MOUSE` | Wireless mouse | case (accents are folded too: `cafe` finds "Café") |

- **Laptop-friendly settings**: `number_of_replicas: 0` (with one node the index is
  `green`), machine learning disabled (saves memory), disk threshold disabled (with the disk
  95% full ES would make the indices read-only) and `action.auto_create_index=false`.

## Tests

Every layer is tested without bringing up the whole stack:

| Command | What it checks | Needs |
|---|---|---|
| `cd front && npm test` | Components, hooks and the API client (MSW) | Node |
| `cd api && cargo test` | Validation, errors, handlers with fakes, ES client (wiremock) | Rust |
| `cd sink && cargo test` | Decoding, dedupe, backoff, error policy, ES client | Rust |
| `python3 -m unittest discover -s debezium/tests` | Connector JSON ↔ SQL ↔ compose ↔ scripts | Python (+ Docker CLI for the compose checks) |
| `python3 -m unittest discover -s kafka/tests` | Topics ↔ Debezium ↔ sink ↔ compose | Python (+ Docker CLI for the compose checks) |
| `python3 -m unittest discover -s elasticsearch/tests` | Postgres columns ↔ mapping ↔ fields the sink writes | Python (+ Docker CLI for the compose checks) |
| `./postgres/test.sh` | Schema, permissions, CDC setup + the API's real SQL (`SKIP_API=1`: schema only) | Docker (Postgres only) |
| `./kafka/test.sh` | Topics, auto-create disabled, compaction (`SKIP_COMPACTION=1` to skip it, ~2–3 min) | Docker (Kafka only) |
| `./sink/test.sh` | Unit tests + integration with a real Kafka (ES mocked) | Docker (Kafka only) |
| `./elasticsearch/test.sh` | Template, alias, analyzer, the API's real search, the sink's real writes, `reindex.sh` | Docker (ES only) |

The contract tests catch names that must match across files (publication, slot, topics,
mapping...), where a typo would only break the pipeline at runtime. The `test.sh` scripts
start only what they need, in a separate compose project with its own volume, and remove it
at the end. `./sink/test.sh` uses host port 29092, so the main stack must be down.

For local development: Rust (edition 2024) and a C/C++ toolchain (`make`, `g++`, `perl`,
used to build librdkafka for the sink), Node 24 and Python 3.10+.

## Guided tour (to watch the flow)

### 1. The initial snapshot
On startup, Debezium takes a "picture" of the table. In the Elasticsearch panel you will see
the 3 seed products with op `snapshot` (`"op": "r"` in the event).

### 2. An INSERT travels through the pipeline
Add a product and watch the Elasticsearch panel: it shows up in a fraction of a second.
Follow the event:

```bash
# sink logs: you will see "batch applied messages=1 indexed=1 ..."
docker compose logs -f es-sink

# the raw event in Kafka
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 --topic cdc.public.products --from-beginning \
  --formatter-property print.key=true
```

You can see the same in Kafka UI → Topics → `cdc.public.products` → Messages.

### 3. Anatomy of a Debezium event

```json
{
  "before": { "id": 1, "name": "Mechanical keyboard", "price": 89.9, ... },
  "after":  { "id": 1, "name": "Mechanical keyboard PRO", "price": 99.9, ... },
  "source": { "connector": "postgresql", "table": "products", "lsn": 26801624, "txId": 749, ... },
  "op": "u",
  "ts_ms": 1796865478065
}
```

- `op`: `r` snapshot, `c` create, `u` update, `d` delete.
- `before` / `after`: the row before and after. On a delete, `after` is `null`.
  `before` is complete because the table uses `REPLICA IDENTITY FULL` (see `postgres/initdb/02-schema.sql`).
- `source.lsn`: the position in the WAL. It is what Debezium stores as "where I am".
- The message **key** is `{"id": 1}`. Kafka partitions by key, so all the changes to a row
  go to the same partition and **keep their order**.
- A delete is followed by a **tombstone**: same key, `null` value. The sink ignores it; it
  lets Kafka compaction eventually remove the key (see [Kafka](#kafka)).

### 4. Eventual consistency: stop the sink
```bash
docker compose stop es-sink
```
Edit and delete products in the Postgres panel. The Elasticsearch one **does not change**:
Elasticsearch is behind, but Postgres is fine and the events pile up in Kafka. Watch the
**lag** grow in Kafka UI → Consumers → `es-sink`.

```bash
docker compose start es-sink
```
The sink resumes from its last committed offset and catches up by itself. Nothing is lost.

### 5. Debezium down
```bash
docker compose stop connect
# make some changes in the front...
docker compose start connect
```
The changes are not lost: Postgres retains them in the **replication slot** until Debezium
confirms them. You can see it with the `cdc_slot_status` view:

```bash
docker compose exec postgres psql -U app -d catalog -c "SELECT * FROM cdc_slot_status;"
```
With `connect` stopped you will see `active = f` and `retained_wal` growing with each change.
When Debezium reconnects (~30 s, mostly JVM startup), `docker compose logs postgres` shows
its replication commands (`START_REPLICATION SLOT "debezium_products" LOGICAL ...`).

### 6. The slot that fills the disk (and the cap that prevents it)
An unconsumed slot forces Postgres to keep **all** the WAL since then. Without a limit, a
Debezium that is down for a weekend can fill the disk and take down Postgres (and the API
with it). That is why `postgres/postgresql.conf` sets `max_slot_wal_keep_size = 256MB`: once
exceeded, Postgres **invalidates the slot** instead of crashing.

```bash
docker compose stop connect
# generate ~300 MB of WAL in a scratch table (as superuser)
docker compose exec postgres psql -U postgres -d catalog \
  -c "CREATE TABLE noise AS SELECT g, md5(g::text) FROM generate_series(1, 3000000) g; CHECKPOINT;"
docker compose exec postgres psql -U app -d catalog -c "SELECT * FROM cdc_slot_status;"
#  wal_status = lost   and in the logs:  invalidating obsolete replication slot "debezium_products"
```
The source of truth is protected at the expense of CDC: the changes made in the meantime are
no longer in the WAL, so Debezium cannot resume from its last position.

Watch how it shows up: after starting `connect`, the connector stays **`RUNNING`** (it
retries every 2 s for ~30 min before failing), but no change arrives. The real signals are
`wal_status = lost` in `cdc_slot_status` and this warning in `docker compose logs connect`:
`Cannot obtain valid replication slot 'debezium_products' ... during attempt N out of 900`.
Lesson: the connector status is not enough to monitor CDC; you have to watch the slot.

Recovery means re-syncing from scratch with a **fresh snapshot**:
```bash
docker compose exec postgres psql -U postgres -d catalog -c "DROP TABLE noise;"
docker compose start connect
./debezium/resync.sh
```
`resync.sh` stops the connector, drops the invalidated slot and the connector offsets (Kafka
Connect's offsets API), recreates the empty index, skips the old events in the topic and
resumes: without offsets, Debezium takes a full snapshot (`op = r`) and creates a new slot.
The index is recreated because a snapshot only emits the rows that **exist**: a `DELETE`
lost in the gap would leave a ghost document in Elasticsearch.

### 7. Rebuild Elasticsearch from scratch
The topic is **compacted**: Kafka always keeps the latest event of each product, so it holds
the full state of the table and you can "rewind" at any time:
```bash
docker compose stop es-sink
# "products" is an alias: delete the index it points to; es-init creates an empty one
curl -X DELETE "localhost:9200/$(curl -s 'localhost:9200/_cat/aliases/products?h=index')"
docker compose run --rm es-init
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 \
  --group es-sink --reset-offsets --to-earliest --topic cdc.public.products --execute
docker compose start es-sink
```
The index is rebuilt by replaying the latest event of each product. After editing a product
several times (wait ~1 min for the segment to close), the front will show gaps in the
offsets: those are the old events compaction removed.
If the reset answers that the group is in `PreparingRebalance`, wait a few seconds for Kafka
to notice the consumer left, and run it again.

### 8. Inspect the connector
```bash
curl -s localhost:8083/connectors/products-postgres-source/status
# the password does not show up: the connector stores ${env:DEBEZIUM_DB_PASSWORD}
curl -s localhost:8083/connectors/products-postgres-source/config
```

### 9. An event that goes to the DLQ
The index has a strict mapping (`dynamic: strict`): an unknown field is an error. Add a
column in Postgres and edit a product:
```bash
docker compose exec postgres psql -U postgres -d catalog \
  -c "ALTER TABLE products ADD COLUMN stock integer NOT NULL DEFAULT 0;"
# edit a product in the front: it changes in Postgres, NOT in Elasticsearch
docker compose logs es-sink | grep DLQ
#  message to the DLQ: HTTP 400 strict_dynamic_mapping_exception: ... [stock] ...
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 \
  --topic cdc.public.products.dlq --from-beginning --formatter-property print.headers=true
```
The sink does not get stuck: the other products keep reaching Elasticsearch, and the failed
event stays in the DLQ with the reason in its headers (`dlq.reason`, `dlq.attempts`,
`dlq.source.offset`...).

To fix it **without interrupting searches**: add `"stock": { "type": "integer" }` to
`elasticsearch/products-template.json` and run `./elasticsearch/reindex.sh`. It creates
`products-v2` with the new mapping, copies the documents and moves the alias in one atomic
operation (meanwhile the sink is stopped and the API keeps searching `products-v1`). Then
edit the product again, or run `./debezium/resync.sh` to reapply everything. Also add the
column to `postgres/initdb/02-schema.sql`: the `elasticsearch/tests` contract test checks
that columns and mapping match.

### 10. The heartbeat
Every 10 s Debezium writes to `debezium_heartbeat`, so the slot advances even when `products`
does not change. You can see it in `cdc_slot_status` (`confirmed_flush_lsn` moves by itself)
and in the `__debezium-heartbeat.cdc` topic in Kafka UI.

## Design decisions (and why)

- **A custom sink instead of a Kafka Connect connector.** There is an Elasticsearch Sink
  connector for Kafka Connect, but writing the consumer by hand (`sink/`) exposes the logic:
  read the event, decide by `op`, write, set aside what fails into the DLQ and **only then**
  commit the offset.
- **At-least-once + idempotency.** The sink commits the offset after writing to ES. If it
  crashes halfway it will reprocess some events; that is fine because it uses the Postgres
  `id` as the document `_id` (writing the same thing twice gives the same result).
- **Schemaless JSON** in the converters, so messages are readable in Kafka UI. In production
  Avro/Protobuf with a Schema Registry is the usual choice.
- **`decimal.handling.mode=double`** so `NUMERIC` arrives as a number and not as
  base64-encoded bytes.
- **The API never writes to Elasticsearch.** That is the rule that makes everything work.
- **Minimal, non-root images.** The API and the sink run on `distroless/cc:nonroot` (no
  shell) and the front on `nginx-unprivileged`, which listens on container port 8080.

## Layout

```
.
├── docker-compose.yml
├── .env.example                      # demo credentials (copy to .env to change them)
├── postgres/
│   ├── postgresql.conf               # wal_level, slot limits, logs (commented)
│   ├── initdb/                       # 01 roles · 02 schema · 03 CDC · 04 seed
│   ├── tests/schema_test.sql         # schema, permissions and CDC tests
│   └── test.sh                       # throwaway Postgres + tests (no compose stack)
├── debezium/
│   ├── postgres-connector.json       # connector configuration
│   ├── register.sh                   # registers it via REST and waits for RUNNING
│   ├── resync.sh                     # recovery after the slot is invalidated
│   └── tests/test_contracts.py       # JSON ↔ SQL ↔ compose ↔ scripts consistency
├── kafka/
│   ├── create-topics.sh              # topics + config (compaction), idempotent
│   ├── tests/test_contracts.py       # topics ↔ Debezium ↔ sink ↔ compose
│   └── test.sh                       # Kafka only: topics, auto-create, compaction
├── elasticsearch/
│   ├── products-template.json        # settings, analyzer and mapping (single source of truth)
│   ├── init.sh                       # template + products-v1 + alias (es-init)
│   ├── reindex.sh                    # mapping change without interrupting searches
│   ├── tests/test_contracts.py       # Postgres columns ↔ mapping ↔ sink
│   └── test.sh                       # ES only: template, alias, search, reindex
├── sink/                             # Rust: Kafka -> Elasticsearch
│   ├── src/event.rs                  # Debezium event -> action (index / delete)
│   ├── src/processor.rs              # batch: dedupe, _bulk, retries, DLQ
│   ├── src/es.rs                     # _bulk client and per-item error classification
│   ├── src/kafka.rs                  # batch consumer, DLQ producer, commit
│   ├── tests/kafka_it.rs             # integration with a real Kafka (mocked ES)
│   ├── tests/es_it.rs                # writes against a real ES
│   └── test.sh                       # unit + Kafka only + integration
├── api/                              # Rust: axum + sqlx + reqwest
│   ├── src/routes.rs                 # endpoints
│   ├── src/repo.rs                   # Postgres (ProductRepo trait)
│   ├── src/search.rs                 # Elasticsearch (SearchIndex trait) and the query
│   └── tests/                        # handlers (fakes), real Postgres, real ES
└── front/                            # React + Vite (one screen, 3 panels)
    ├── src/api/                      # typed HTTP client
    ├── src/hooks/                    # TanStack Query: queries and mutations
    ├── src/components/               # panels + tests (*.test.tsx)
    ├── src/test/                     # Vitest setup + MSW mocks
    ├── Dockerfile                    # Vite build -> nginx-unprivileged
    └── nginx.conf                    # static files + /api proxy
```

## Ideas to explore further

- Add a second table (e.g. `categories`) and denormalize it into the ES document.
- Use Debezium's `ExtractNewRecordState` SMT to publish only the `after` state.
- Replace the sink with the official Elasticsearch connector for Kafka Connect.
- Move everything to Kubernetes (Strimzi for Kafka and Debezium, ECK for Elasticsearch).
