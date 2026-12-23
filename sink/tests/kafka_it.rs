//! Integration test against a real Kafka (Elasticsearch mocked with wiremock).
//! Marked #[ignore]: run by ./sink/test.sh, which starts only Kafka.
//!
//!     KAFKA_BOOTSTRAP=localhost:29092 cargo test --test kafka_it -- --ignored

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use rdkafka::{
    ClientConfig, Message, Offset, TopicPartitionList,
    consumer::{Consumer, StreamConsumer},
    message::Headers,
    producer::{FutureProducer, FutureRecord},
};
use sd01_sink::{config::Config, kafka, retry::Backoff};
use serde_json::{Value, json};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate, matchers::method};

const TOPIC: &str = "cdc.public.products";
const DLQ: &str = "cdc.public.products.dlq";

fn bootstrap() -> String {
    std::env::var("KAFKA_BOOTSTRAP").unwrap_or_else(|_| "localhost:29092".into())
}

/// Fake `_bulk`: records each request and rejects (400, strict mapping) the document with id 3.
struct BulkResponder(Arc<Mutex<Vec<Vec<Value>>>>);

impl Respond for BulkResponder {
    fn respond(&self, req: &Request) -> ResponseTemplate {
        let lines: Vec<Value> =
            std::str::from_utf8(&req.body).unwrap().lines().map(|l| serde_json::from_str(l).unwrap()).collect();
        let items: Vec<Value> = lines
            .iter()
            .filter_map(|l| {
                let (op, meta) = l.as_object()?.iter().next()?;
                if op != "index" && op != "delete" {
                    return None; // document line
                }
                let id = meta["_id"].as_str().unwrap();
                Some(if id == "3" {
                    json!({ op: { "_id": id, "status": 400,
                        "error": { "type": "strict_dynamic_mapping_exception", "reason": "field [stock] not allowed" } } })
                } else {
                    json!({ op: { "_id": id, "status": 200 } })
                })
            })
            .collect();
        self.0.lock().unwrap().push(lines);
        ResponseTemplate::new(200).set_body_json(json!({ "errors": true, "items": items }))
    }
}

fn event(op: &str, id: i64, name: &str) -> String {
    let row = json!({ "id": id, "name": name, "description": "", "price": 1.0,
                      "created_at": "2026-12-10T10:00:00Z", "updated_at": "2026-12-10T10:00:00Z" });
    let (before, after) = if op == "d" { (row, Value::Null) } else { (Value::Null, row) };
    json!({ "before": before, "after": after, "op": op, "source": { "lsn": 1, "ts_ms": 1 } }).to_string()
}

async fn produce(messages: &[(i64, Option<String>)]) {
    let producer: FutureProducer = ClientConfig::new().set("bootstrap.servers", bootstrap()).create().unwrap();
    for (id, payload) in messages {
        let key = json!({ "id": id }).to_string();
        let mut rec = FutureRecord::<str, str>::to(TOPIC).key(&key);
        if let Some(p) = payload {
            rec = rec.payload(p);
        }
        producer.send(rec, Duration::from_secs(10)).await.map_err(|(e, _)| e).unwrap();
    }
}

#[tokio::test]
#[ignore = "needs Kafka (KAFKA_BOOTSTRAP)"]
async fn consumes_applies_in_bulk_dead_letters_and_commits_offsets() {
    // ---- Fake Elasticsearch
    let es = MockServer::start().await;
    let bulks = Arc::new(Mutex::new(Vec::new()));
    Mock::given(method("HEAD")).respond_with(ResponseTemplate::new(200)).mount(&es).await;
    Mock::given(method("POST")).respond_with(BulkResponder(bulks.clone())).mount(&es).await;

    // ---- Events: id 1 created and edited, id 2 created and deleted (+ tombstone),
    //      a corrupt message and id 3, which ES rejects
    produce(&[
        (1, Some(event("c", 1, "Keyboard"))),
        (1, Some(event("u", 1, "Keyboard PRO"))),
        (2, Some(event("c", 2, "Monitor"))),
        (9, Some("{this is not json".into())),
        (3, Some(event("c", 3, "Mouse"))),
        (2, Some(event("d", 2, "Monitor"))),
        (2, None),
    ])
    .await;

    // ---- Sink
    let group = format!("it-{}", std::process::id());
    let cfg = Config {
        kafka_bootstrap: bootstrap(),
        kafka_topic: TOPIC.into(),
        kafka_group: group.clone(),
        dlq_topic: DLQ.into(),
        es_url: es.uri(),
        es_index: "products".into(),
        batch_max_size: 500,
        batch_max_wait: Duration::from_millis(300),
        max_attempts: 3,
        backoff: Backoff::new(Duration::from_millis(50), Duration::from_millis(500)),
    };
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let sink = tokio::spawn(kafka::run(cfg, async {
        stop_rx.await.ok();
    }));

    // ---- Read the DLQ until the 2 expected messages show up
    let dlq: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap())
        .set("group.id", format!("{group}-dlq-reader"))
        .set("auto.offset.reset", "earliest")
        .create()
        .unwrap();
    dlq.subscribe(&[DLQ]).unwrap();
    let mut letters = Vec::new();
    while letters.len() < 2 {
        let m = tokio::time::timeout(Duration::from_secs(60), dlq.recv()).await.expect("empty DLQ").unwrap();
        let headers: Vec<(String, String)> = m
            .headers()
            .map(|h| {
                h.iter()
                    .map(|h| (h.key.to_string(), String::from_utf8_lossy(h.value.unwrap_or_default()).into_owned()))
                    .collect()
            })
            .unwrap_or_default();
        letters.push((String::from_utf8_lossy(m.key().unwrap()).into_owned(), headers));
    }

    stop_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(30), sink).await.expect("the sink did not stop").unwrap().unwrap();

    // ---- DLQ: the corrupt one (never reached ES) and the one rejected by the mapping, with headers
    let header = |i: usize, k: &str| letters[i].1.iter().find(|(key, _)| key == k).map(|(_, v)| v.clone()).unwrap();
    assert_eq!(letters[0].0, r#"{"id":9}"#, "the original key is kept");
    assert!(header(0, "dlq.reason").starts_with("invalid JSON"));
    assert_eq!(header(0, "dlq.attempts"), "0");
    assert_eq!(letters[1].0, r#"{"id":3}"#);
    assert!(header(1, "dlq.reason").contains("strict_dynamic_mapping_exception"));
    assert_eq!(header(1, "dlq.attempts"), "1");
    assert_eq!(header(1, "dlq.source.topic"), TOPIC);

    // ---- ES: everything in one _bulk request, deduplicated (id 1 only with its latest version)
    let bulks = bulks.lock().unwrap();
    assert_eq!(bulks.len(), 1, "a single _bulk for the whole batch: {bulks:?}");
    let actions: Vec<String> = bulks[0]
        .iter()
        .filter_map(|l| l.as_object()?.iter().next().filter(|(op, _)| *op == "index" || *op == "delete"))
        .map(|(op, m)| format!("{op} {}", m["_id"].as_str().unwrap()))
        .collect();
    assert_eq!(actions, ["index 1", "index 3", "delete 2"]);
    assert!(bulks[0].iter().any(|l| l["name"] == "Keyboard PRO"));

    // ---- Offsets committed up to the end of the topic
    let check: StreamConsumer =
        ClientConfig::new().set("bootstrap.servers", bootstrap()).set("group.id", &group).create().unwrap();
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition(TOPIC, 0);
    let committed = check.committed_offsets(tpl, Duration::from_secs(10)).unwrap();
    let (_, high) = check.fetch_watermarks(TOPIC, 0, Duration::from_secs(10)).unwrap();
    assert_eq!(committed.elements()[0].offset(), Offset::Offset(high));
}
