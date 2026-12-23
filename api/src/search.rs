use std::time::Duration;

use async_trait::async_trait;
use reqwest::StatusCode;
use serde::Deserialize;
use serde_json::{Map, Value, json};

use crate::error::ApiError;

/// Maximum documents returned per search.
pub const SEARCH_SIZE: usize = 100;

/// Reads from the Elasticsearch replica. The API never writes to it.
#[async_trait]
pub trait SearchIndex: Send + Sync {
    /// Returns the documents (`_source` + `_score`) exactly as the sink indexed them.
    async fn search(&self, q: &str) -> Result<Vec<Value>, ApiError>;
}

/// Body of `_search`, or everything if `q` is empty. Combines (one match is enough):
///
/// - **Search as you type** (`bool_prefix` on the `search_as_you_type` field):
///   "mech" finds "Mechanical keyboard", "wire mou" finds "Wireless mouse".
/// - **Typo tolerance** (`fuzziness: AUTO`): "monitr" finds "Monitor".
///
/// The index analyzer (`elasticsearch/products-template.json`) also ignores case and accents
/// and reduces plurals: "KEYBOARDS" finds it too.
pub fn build_query(q: &str) -> Value {
    let q = q.trim();
    let query = if q.is_empty() {
        json!({ "match_all": {} })
    } else {
        json!({ "bool": {
            "should": [
                { "multi_match": {
                    "query": q, "type": "bool_prefix",
                    "fields": ["name^3", "name._2gram^3", "name._3gram^3", "description"]
                } },
                { "multi_match": { "query": q, "fields": ["name^2", "description"], "fuzziness": "AUTO" } }
            ],
            "minimum_should_match": 1
        } })
    };
    json!({ "query": query, "size": SEARCH_SIZE, "sort": [{ "_score": "desc" }, { "id": "asc" }] })
}

#[derive(Deserialize)]
struct SearchResponse {
    hits: Hits,
}

#[derive(Deserialize)]
struct Hits {
    hits: Vec<Hit>,
}

#[derive(Deserialize)]
struct Hit {
    #[serde(rename = "_source")]
    source: Map<String, Value>,
    #[serde(rename = "_score")]
    score: Option<f64>,
}

/// Elasticsearch HTTP client (reuses connections across requests).
pub struct EsClient {
    http: reqwest::Client,
    base_url: String,
    index: String,
}

impl EsClient {
    pub fn new(base_url: impl Into<String>, index: impl Into<String>) -> Self {
        let http = reqwest::Client::builder().timeout(Duration::from_secs(5)).build().expect("HTTP client");
        Self { http, base_url: base_url.into().trim_end_matches('/').to_string(), index: index.into() }
    }
}

#[async_trait]
impl SearchIndex for EsClient {
    async fn search(&self, q: &str) -> Result<Vec<Value>, ApiError> {
        let url = format!("{}/{}/_search", self.base_url, self.index);
        let res = self
            .http
            .post(&url)
            .json(&build_query(q))
            .send()
            .await
            .map_err(|e| ApiError::SearchUnavailable(e.to_string()))?;

        match res.status() {
            // The index does not exist yet (es-init has not run yet)
            StatusCode::NOT_FOUND => return Ok(Vec::new()),
            s if !s.is_success() => {
                let body = res.text().await.unwrap_or_default();
                return Err(ApiError::Search(format!("HTTP {s}: {body}")));
            }
            _ => {}
        }

        let body: SearchResponse = res.json().await.map_err(|e| ApiError::Search(e.to_string()))?;
        Ok(body
            .hits
            .hits
            .into_iter()
            .map(|h| {
                let mut doc = h.source;
                doc.insert("_score".into(), h.score.map_or(Value::Null, Value::from));
                Value::Object(doc)
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use wiremock::matchers::{body_json, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[test]
    fn empty_query_is_match_all() {
        for q in ["", "   "] {
            assert_eq!(build_query(q)["query"], json!({ "match_all": {} }));
        }
    }

    #[test]
    fn text_query_combines_prefix_and_typos() {
        let body = build_query("  monitr ");
        let should = body["query"]["bool"]["should"].as_array().unwrap();
        assert_eq!(body["query"]["bool"]["minimum_should_match"], 1);
        assert_eq!(should[0]["multi_match"]["type"], "bool_prefix");
        assert_eq!(should[0]["multi_match"]["query"], "monitr");
        assert_eq!(should[1]["multi_match"]["fuzziness"], "AUTO");
        assert_eq!(should[1]["multi_match"]["query"], "monitr");
        assert_eq!(body["size"], SEARCH_SIZE);
    }

    #[tokio::test]
    async fn returns_source_plus_score() {
        let es = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/products/_search"))
            .and(body_json(build_query("keyboard")))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "hits": { "hits": [
                    { "_id": "1", "_score": 1.5, "_source": { "id": 1, "name": "Keyboard", "_cdc": { "op": "insert" } } },
                    { "_id": "2", "_score": null, "_source": { "id": 2, "name": "Keyboard 2" } }
                ] }
            })))
            .expect(1)
            .mount(&es)
            .await;

        let docs = EsClient::new(es.uri() + "/", "products").search("keyboard").await.unwrap();
        assert_eq!(
            docs,
            vec![
                json!({ "id": 1, "name": "Keyboard", "_cdc": { "op": "insert" }, "_score": 1.5 }),
                json!({ "id": 2, "name": "Keyboard 2", "_score": null }),
            ]
        );
    }

    #[tokio::test]
    async fn missing_index_returns_an_empty_list() {
        let es = MockServer::start().await;
        Mock::given(path("/products/_search")).respond_with(ResponseTemplate::new(404)).mount(&es).await;
        assert!(EsClient::new(es.uri(), "products").search("").await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn elasticsearch_error_is_bad_gateway() {
        let es = MockServer::start().await;
        Mock::given(path("/products/_search"))
            .respond_with(ResponseTemplate::new(500).set_body_string("boom"))
            .mount(&es)
            .await;
        let err = EsClient::new(es.uri(), "products").search("").await.unwrap_err();
        assert!(matches!(err, ApiError::Search(ref m) if m.contains("boom")), "{err:?}");
    }

    #[tokio::test]
    async fn elasticsearch_down_is_service_unavailable() {
        // Closed port: the connection is refused
        let err = EsClient::new("http://127.0.0.1:1", "products").search("").await.unwrap_err();
        assert!(matches!(err, ApiError::SearchUnavailable(_)), "{err:?}");
    }
}
