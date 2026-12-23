//! The sink against a real Elasticsearch with the project's template.
//! Marked #[ignore]: run by ./elasticsearch/test.sh (starts only Elasticsearch).
//!
//!     ES_URL=http://localhost:19200 cargo test --test es_it -- --ignored

use sd01_sink::{
    es::{EsClient, Indexer, ItemResult},
    event::{Decoded, Record, decode},
};
use serde_json::{Value, json};

fn es_url() -> String {
    std::env::var("ES_URL").expect("ES_URL for the Elasticsearch tests")
}

/// An action built from a Debezium event in the real format (ISO dates, NUMERIC as double...).
fn action(offset: i64, op: &str, row: Value) -> sd01_sink::event::Action {
    let (before, after) = if op == "d" { (row, Value::Null) } else { (Value::Null, row) };
    let ev = json!({ "before": before, "after": after, "op": op,
                     "source": { "lsn": 26801624, "ts_ms": 1_796_865_478_065_i64 } });
    let rec = Record { topic: "t".into(), partition: 0, offset, key: None, payload: Some(ev.to_string().into_bytes()) };
    match decode(&rec) {
        Decoded::Apply(a) => a,
        other => panic!("{other:?}"),
    }
}

fn row(id: i64) -> Value {
    json!({ "id": id, "name": "Mechanical keyboard", "description": "test", "price": 89.9,
            "created_at": "2026-12-10T10:00:00.123456Z", "updated_at": "2026-12-10T11:30:00.654321Z" })
}

#[tokio::test]
#[ignore = "needs Elasticsearch (ES_URL)"]
async fn real_es_accepts_sink_documents_and_rejects_unknown_fields() {
    let es = EsClient::new(&es_url(), "products");
    es.ensure_index().await.expect("the 'products' alias must exist (es-init)");

    // A new Postgres column the mapping does not know (README, step "An event that goes to the DLQ")
    let mut with_stock = row(8002);
    with_stock["stock"] = json!(5);

    let (a, b, c, d) =
        (action(1, "c", row(8001)), action(2, "u", with_stock), action(3, "d", row(8003)), action(4, "r", row(8004)));
    let res = es.bulk(&[&a, &b, &c, &d]).await.unwrap();

    assert_eq!(res[0], ItemResult::Ok, "a normal document with dates and _cdc");
    assert!(
        matches!(&res[1], ItemResult::Permanent(m) if m.contains("strict_dynamic_mapping_exception") && m.contains("stock")),
        "{:?}",
        res[1]
    );
    assert_eq!(res[2], ItemResult::Ok, "deleting something that does not exist is not an error");
    assert_eq!(res[3], ItemResult::Ok);

    // The document got the CDC metadata and was written to the index behind the alias
    let http = reqwest::Client::new();
    let doc: Value = http.get(format!("{}/products/_doc/8001", es_url())).send().await.unwrap().json().await.unwrap();
    assert!(doc["_index"].as_str().unwrap().starts_with("products-v"), "{doc}");
    assert_eq!(doc["_source"]["_cdc"]["op"], "insert");
    assert_eq!(doc["_source"]["_cdc"]["kafka_offset"], 1);

    // A real delete
    let del = action(5, "d", row(8001));
    let d2 = action(6, "d", row(8004));
    assert_eq!(es.bulk(&[&del, &d2]).await.unwrap(), [ItemResult::Ok, ItemResult::Ok]);
    let status = http.get(format!("{}/products/_doc/8001", es_url())).send().await.unwrap().status();
    assert_eq!(status, 404);
}
