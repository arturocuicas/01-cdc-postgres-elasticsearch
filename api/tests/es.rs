//! Search tests against a real Elasticsearch with the project's template.
//! Marked #[ignore]: run by ./elasticsearch/test.sh (starts only Elasticsearch).
//!
//!     ES_URL=http://localhost:19200 cargo test --test es -- --ignored

use sd01_api::search::{EsClient, SearchIndex};
use serde_json::json;

fn es_url() -> String {
    std::env::var("ES_URL").expect("ES_URL for the Elasticsearch tests")
}

/// Indexes the 3 seed products plus one with accents into the "products" alias (high ids to avoid clashes).
async fn seed(http: &reqwest::Client) {
    let docs = [
        (9001, "Mechanical keyboard", "Brown switches, US layout"),
        (9002, "Monitor 27\"", "IPS 1440p 144Hz"),
        (9003, "Wireless mouse", "Optical sensor, 16k DPI"),
        (9004, "Café espresso machine", "15 bar pump"),
    ];
    let mut body = String::new();
    for (id, name, desc) in docs {
        body += &format!(
            "{}\n{}\n",
            json!({ "index": { "_id": id.to_string() } }),
            json!({ "id": id, "name": name, "description": desc, "price": 1.0 })
        );
    }
    let res = http
        .post(format!("{}/products/_bulk?refresh=true", es_url()))
        .header("Content-Type", "application/x-ndjson")
        .body(body)
        .send()
        .await
        .unwrap();
    let res: serde_json::Value = res.json().await.unwrap();
    assert_eq!(res["errors"], false, "{res}");
}

#[tokio::test]
#[ignore = "needs Elasticsearch (ES_URL)"]
async fn real_search_with_plurals_prefixes_typos_and_accents() {
    let http = reqwest::Client::new();
    seed(&http).await;
    let es = EsClient::new(es_url(), "products");

    for (q, expected) in [
        ("keyboards", "Mechanical keyboard"), // plural
        ("mech", "Mechanical keyboard"),      // prefix (search as you type)
        ("wire mou", "Wireless mouse"),       // prefixes of several words
        ("monitr", "Monitor 27\""),           // typo
        ("MOUSE", "Wireless mouse"),          // case
        ("optical sensor", "Wireless mouse"), // in the description
        ("switch", "Mechanical keyboard"),    // stemming in the description ("switches")
        ("cafe", "Café espresso machine"),    // without the accent
    ] {
        let names: Vec<String> = es
            .search(q)
            .await
            .unwrap()
            .iter()
            .filter(|d| d["id"].as_i64().unwrap() > 9000)
            .map(|d| d["name"].as_str().unwrap().to_string())
            .collect();
        assert_eq!(names.first().map(String::as_str), Some(expected), "q = {q:?} -> {names:?}");
    }
    let none = es.search("xyzzy").await.unwrap();
    assert!(none.iter().all(|d| d["id"].as_i64().unwrap() < 9000), "{none:?}");
    assert_eq!(es.search("").await.unwrap().iter().filter(|d| d["id"].as_i64().unwrap() > 9000).count(), 4);

    for id in 9001..=9004 {
        http.delete(format!("{}/products/_doc/{id}?refresh=true", es_url())).send().await.unwrap();
    }
}
