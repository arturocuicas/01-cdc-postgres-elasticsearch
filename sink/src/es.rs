use std::time::Duration;

use async_trait::async_trait;
use reqwest::StatusCode;
use serde_json::Value;

use crate::{bulk, event::Action};

/// Result for one document within a `_bulk` request.
#[derive(Debug, Clone, PartialEq)]
pub enum ItemResult {
    Ok,
    /// Transient failure of that document (429, 5xx: shard unavailable, queue full...).
    Retryable(String),
    /// A failure that retrying will not fix (400: mapping, invalid document...).
    Permanent(String),
}

/// Failure of the whole `_bulk` request.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum BulkError {
    /// Could not talk to Elasticsearch (network, 5xx, 429): not the messages' fault.
    #[error("Elasticsearch unavailable: {0}")]
    Unavailable(String),
    /// Elasticsearch rejected the whole request (4xx): no document was applied.
    #[error("_bulk request rejected: {0}")]
    Rejected(String),
}

/// Where writes go. A trait so the processor can be tested without Elasticsearch.
#[async_trait]
pub trait Indexer: Send + Sync {
    /// Applies the actions and returns one result per action, in the same order.
    async fn bulk(&self, actions: &[&Action]) -> Result<Vec<ItemResult>, BulkError>;
}

/// Classifies the result of a `_bulk` item.
pub fn classify(op: &str, status: u16, error: Option<&Value>) -> ItemResult {
    let reason = || match error {
        Some(e) => format!(
            "HTTP {status} {}: {}",
            e["type"].as_str().unwrap_or("error"),
            e["reason"].as_str().unwrap_or_default()
        ),
        None => format!("HTTP {status}"),
    };
    match status {
        200..=299 => ItemResult::Ok,
        // Deleting a document that does not exist: the final state is already the desired one
        404 if op == "delete" => ItemResult::Ok,
        429 | 500..=599 => ItemResult::Retryable(reason()),
        _ => ItemResult::Permanent(reason()),
    }
}

pub struct EsClient {
    http: reqwest::Client,
    base_url: String,
    index: String,
}

impl EsClient {
    pub fn new(base_url: &str, index: &str) -> Self {
        let http = reqwest::Client::builder().timeout(Duration::from_secs(30)).build().expect("HTTP client");
        Self { http, base_url: base_url.trim_end_matches('/').to_string(), index: index.to_string() }
    }

    /// Waits for the target alias (or index) to exist. It does not create it: the mapping and
    /// the alias are defined in `elasticsearch/products-template.json` and applied by `es-init`,
    /// so there is a single source of truth. If it does not exist yet, returns `Unavailable`
    /// and the caller retries.
    pub async fn ensure_index(&self) -> Result<(), BulkError> {
        let url = format!("{}/{}", self.base_url, self.index);
        let res = self.http.head(&url).send().await.map_err(|e| BulkError::Unavailable(e.to_string()))?;
        match res.status() {
            StatusCode::OK => Ok(()),
            StatusCode::NOT_FOUND => {
                Err(BulkError::Unavailable(format!("'{}' does not exist yet (es-init creates it)", self.index)))
            }
            s => Err(BulkError::Unavailable(format!("HEAD {url}: HTTP {s}"))),
        }
    }
}

#[async_trait]
impl Indexer for EsClient {
    async fn bulk(&self, actions: &[&Action]) -> Result<Vec<ItemResult>, BulkError> {
        let now_ms = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as i64;
        let res = self
            .http
            .post(format!("{}/_bulk", self.base_url))
            .header("Content-Type", "application/x-ndjson")
            .body(bulk::render(&self.index, actions, now_ms))
            .send()
            .await
            .map_err(|e| BulkError::Unavailable(e.to_string()))?;

        let status = res.status();
        if status.is_server_error() || status == StatusCode::TOO_MANY_REQUESTS {
            return Err(BulkError::Unavailable(format!("HTTP {status}")));
        }
        let body: Value = res.json().await.map_err(|e| BulkError::Unavailable(format!("unreadable response: {e}")))?;
        if !status.is_success() {
            return Err(BulkError::Rejected(format!("HTTP {status}: {}", body["error"])));
        }

        let items =
            body["items"].as_array().ok_or_else(|| BulkError::Unavailable("response without 'items'".into()))?;
        if items.len() != actions.len() {
            return Err(BulkError::Unavailable(format!("{} items for {} actions", items.len(), actions.len())));
        }
        // The index/alias disappeared (e.g. during a resync): an infrastructure problem, not a
        // problem with the documents. The whole batch is retried without the DLQ.
        // (ES has action.auto_create_index=false: it does not recreate it with a guessed mapping.)
        if items.iter().any(|i| {
            i.as_object()
                .and_then(|o| o.values().next())
                .is_some_and(|r| r["error"]["type"] == "index_not_found_exception")
        }) {
            return Err(BulkError::Unavailable(format!("index '{}' does not exist", self.index)));
        }
        Ok(items
            .iter()
            .map(|item| {
                // Each item is {"index": {...}} or {"delete": {...}}
                let (op, result) = item.as_object().and_then(|o| o.iter().next()).expect("_bulk item");
                classify(op, result["status"].as_u64().unwrap_or(0) as u16, result.get("error"))
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::CdcMeta;
    use serde_json::{Map, json};
    use wiremock::matchers::{body_string_contains, header, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn index(id: &str) -> Action {
        Action::Index {
            id: id.into(),
            doc: Map::new(),
            cdc: CdcMeta { op: "insert", lsn: None, source_ts_ms: None, kafka_offset: 0 },
        }
    }

    #[test]
    fn classifies_items() {
        let err = json!({ "type": "mapper_parsing_exception", "reason": "unknown field" });
        assert_eq!(classify("index", 201, None), ItemResult::Ok);
        assert_eq!(classify("delete", 404, None), ItemResult::Ok);
        assert_eq!(classify("index", 404, None), ItemResult::Permanent("HTTP 404".into()));
        assert_eq!(
            classify("index", 400, Some(&err)),
            ItemResult::Permanent("HTTP 400 mapper_parsing_exception: unknown field".into())
        );
        assert!(matches!(classify("index", 429, None), ItemResult::Retryable(_)));
        assert!(matches!(classify("index", 503, None), ItemResult::Retryable(_)));
    }

    #[tokio::test]
    async fn bulk_returns_one_result_per_item() {
        let es = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .and(header("Content-Type", "application/x-ndjson"))
            .and(body_string_contains(r#"{"delete":{"_id":"3","_index":"products"}}"#))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "errors": true,
                "items": [
                    { "index": { "_id": "1", "status": 201 } },
                    { "index": { "_id": "2", "status": 400, "error": { "type": "strict_dynamic_mapping_exception", "reason": "x" } } },
                    { "delete": { "_id": "3", "status": 404 } },
                ]
            })))
            .expect(1)
            .mount(&es)
            .await;

        let (a, b, c) = (index("1"), index("2"), Action::Delete { id: "3".into() });
        let res = EsClient::new(&es.uri(), "products").bulk(&[&a, &b, &c]).await.unwrap();
        assert_eq!(res[0], ItemResult::Ok);
        assert!(matches!(&res[1], ItemResult::Permanent(m) if m.contains("strict_dynamic_mapping_exception")));
        assert_eq!(res[2], ItemResult::Ok);
    }

    #[tokio::test]
    async fn whole_request_errors() {
        let es = MockServer::start().await;
        Mock::given(path("/_bulk")).respond_with(ResponseTemplate::new(503)).up_to_n_times(1).mount(&es).await;
        Mock::given(path("/_bulk"))
            .respond_with(ResponseTemplate::new(400).set_body_json(json!({ "error": { "type": "x" } })))
            .mount(&es)
            .await;
        let client = EsClient::new(&es.uri(), "products");
        let a = index("1");
        assert!(matches!(client.bulk(&[&a]).await, Err(BulkError::Unavailable(_))));
        assert!(matches!(client.bulk(&[&a]).await, Err(BulkError::Rejected(_))));

        let down = EsClient::new("http://127.0.0.1:1", "products");
        assert!(matches!(down.bulk(&[&a]).await, Err(BulkError::Unavailable(_))));
    }

    #[tokio::test]
    async fn missing_index_in_bulk_is_unavailable_not_dlq() {
        let es = MockServer::start().await;
        Mock::given(path("/_bulk"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "errors": true, "items": [
                { "index": { "_id": "1", "status": 404, "error": { "type": "index_not_found_exception", "reason": "no such index [products]" } } }
            ] })))
            .mount(&es)
            .await;
        let a = index("1");
        let res = EsClient::new(&es.uri(), "products").bulk(&[&a]).await;
        assert!(matches!(res, Err(BulkError::Unavailable(ref m)) if m.contains("does not exist")), "{res:?}");
    }

    #[tokio::test]
    async fn ensure_index_waits_for_the_alias_without_creating_it() {
        let es = MockServer::start().await;
        Mock::given(method("HEAD")).and(path("/products")).respond_with(ResponseTemplate::new(200)).mount(&es).await;
        assert_eq!(EsClient::new(&es.uri(), "products").ensure_index().await, Ok(()));

        let es = MockServer::start().await;
        Mock::given(method("HEAD")).respond_with(ResponseTemplate::new(404)).mount(&es).await;
        // It must not try to create it: not a single PUT
        Mock::given(method("PUT")).respond_with(ResponseTemplate::new(200)).expect(0).mount(&es).await;
        let res = EsClient::new(&es.uri(), "products").ensure_index().await;
        assert!(matches!(res, Err(BulkError::Unavailable(ref m)) if m.contains("es-init")), "{res:?}");

        let es = MockServer::start().await;
        Mock::given(method("HEAD")).respond_with(ResponseTemplate::new(503)).mount(&es).await;
        assert!(matches!(EsClient::new(&es.uri(), "p").ensure_index().await, Err(BulkError::Unavailable(_))));
    }
}
