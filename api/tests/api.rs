//! HTTP handler tests with Postgres and Elasticsearch faked in memory.
//! The router is called directly (`oneshot`), without opening ports or starting Docker.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use axum::{
    Router,
    body::Body,
    http::{Method, Request, StatusCode, header},
};
use chrono::{TimeZone, Utc};
use http_body_util::BodyExt;
use sd01_api::{
    AppState,
    error::ApiError,
    models::{Product, ProductIn},
    repo::ProductRepo,
    router,
    search::SearchIndex,
};
use serde_json::{Value, json};
use tower::ServiceExt;

// ------------------------------------------------------------------ fakes

/// In-memory products "table". `fail` simulates Postgres being down.
#[derive(Default)]
struct FakeRepo {
    rows: Mutex<Vec<Product>>,
    fail: bool,
}

fn product(id: i32, name: &str, price: f64) -> Product {
    let ts = Utc.with_ymd_and_hms(2026, 12, 9, 10, 0, 0).unwrap();
    Product { id, name: name.into(), description: String::new(), price, created_at: ts, updated_at: ts }
}

impl FakeRepo {
    fn with(rows: Vec<Product>) -> Self {
        Self { rows: Mutex::new(rows), fail: false }
    }
    fn down() -> Self {
        Self { fail: true, ..Default::default() }
    }
    fn check(&self) -> Result<(), ApiError> {
        if self.fail { Err(ApiError::from(sqlx::Error::PoolTimedOut)) } else { Ok(()) }
    }
}

#[async_trait]
impl ProductRepo for FakeRepo {
    async fn list(&self) -> Result<Vec<Product>, ApiError> {
        self.check()?;
        Ok(self.rows.lock().unwrap().clone())
    }
    async fn create(&self, p: &ProductIn) -> Result<Product, ApiError> {
        self.check()?;
        let mut rows = self.rows.lock().unwrap();
        let id = rows.iter().map(|r| r.id).max().unwrap_or(0) + 1;
        let new = Product { description: p.description.clone(), ..product(id, &p.name, p.price) };
        rows.push(new.clone());
        Ok(new)
    }
    async fn update(&self, id: i32, p: &ProductIn) -> Result<Option<Product>, ApiError> {
        self.check()?;
        let mut rows = self.rows.lock().unwrap();
        Ok(rows.iter_mut().find(|r| r.id == id).map(|r| {
            (r.name, r.description, r.price) = (p.name.clone(), p.description.clone(), p.price);
            r.clone()
        }))
    }
    async fn delete(&self, id: i32) -> Result<bool, ApiError> {
        self.check()?;
        let mut rows = self.rows.lock().unwrap();
        let before = rows.len();
        rows.retain(|r| r.id != id);
        Ok(rows.len() < before)
    }
}

/// Fake index: records the queries it receives and returns fixed documents.
#[derive(Default)]
struct FakeSearch {
    queries: Mutex<Vec<String>>,
    down: bool,
}

#[async_trait]
impl SearchIndex for FakeSearch {
    async fn search(&self, q: &str) -> Result<Vec<Value>, ApiError> {
        self.queries.lock().unwrap().push(q.to_string());
        if self.down {
            return Err(ApiError::SearchUnavailable("connection refused".into()));
        }
        Ok(vec![json!({ "id": 1, "name": "Keyboard", "_score": 1.0, "_cdc": { "op": "snapshot" } })])
    }
}

// ------------------------------------------------------------------ helpers

struct TestApp {
    router: Router,
    repo: Arc<FakeRepo>,
    search: Arc<FakeSearch>,
}

fn app_with(repo: FakeRepo, search: FakeSearch) -> TestApp {
    let (repo, search) = (Arc::new(repo), Arc::new(search));
    let router = router(AppState { products: repo.clone(), search: search.clone() });
    TestApp { router, repo, search }
}

fn app() -> TestApp {
    app_with(FakeRepo::with(vec![product(1, "Keyboard", 89.9), product(2, "Monitor", 329.0)]), FakeSearch::default())
}

impl TestApp {
    async fn call(&self, method: Method, uri: &str, body: Option<&str>) -> (StatusCode, Value) {
        let mut req = Request::builder().method(method).uri(uri);
        if body.is_some() {
            req = req.header(header::CONTENT_TYPE, "application/json");
        }
        let req = req.body(body.map(|b| Body::from(b.to_string())).unwrap_or_default()).unwrap();
        let res = self.router.clone().oneshot(req).await.unwrap();
        let status = res.status();
        let bytes = res.into_body().collect().await.unwrap().to_bytes();
        let json = if bytes.is_empty() { Value::Null } else { serde_json::from_slice(&bytes).unwrap() };
        (status, json)
    }
}

// ------------------------------------------------------------------ Postgres

#[tokio::test]
async fn lists_products() {
    let (status, body) = app().call(Method::GET, "/api/products", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_array().unwrap().len(), 2);
    assert_eq!(
        body[0],
        json!({
            "id": 1, "name": "Keyboard", "description": "", "price": 89.9,
            "created_at": "2026-12-09T10:00:00Z", "updated_at": "2026-12-09T10:00:00Z"
        })
    );
}

#[tokio::test]
async fn creates_a_normalized_product_and_returns_201() {
    let app = app();
    let (status, body) = app
        .call(Method::POST, "/api/products", Some(r#"{"name":"  Webcam ","description":" 1080p ","price":59.99}"#))
        .await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(
        (body["id"].clone(), body["name"].clone(), body["description"].clone()),
        (json!(3), json!("Webcam"), json!("1080p"))
    );
    assert_eq!(app.repo.rows.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn create_without_description_leaves_it_empty() {
    let (status, body) = app().call(Method::POST, "/api/products", Some(r#"{"name":"X","price":1}"#)).await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(body["description"], "");
}

#[tokio::test]
async fn create_with_invalid_data_returns_fastapi_style_422() {
    let app = app();
    let (status, body) = app.call(Method::POST, "/api/products", Some(r#"{"name":" ","price":-1}"#)).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    let locs: Vec<_> = body["detail"].as_array().unwrap().iter().map(|d| d["loc"].clone()).collect();
    assert_eq!(locs, [json!(["body", "name"]), json!(["body", "price"])]);
    assert_eq!(app.repo.rows.lock().unwrap().len(), 2, "must not write anything");
}

#[tokio::test]
async fn create_with_missing_fields_returns_422() {
    let (status, body) = app().call(Method::POST, "/api/products", Some(r#"{"name":"X"}"#)).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert!(body["detail"].as_str().unwrap().contains("price"), "{body}");
}

#[tokio::test]
async fn create_with_malformed_json_returns_400() {
    let (status, body) = app().call(Method::POST, "/api/products", Some("{nope")).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body["detail"].is_string());
}

#[tokio::test]
async fn updates_a_product() {
    let app = app();
    let (status, body) = app
        .call(Method::PUT, "/api/products/1", Some(r#"{"name":"Keyboard PRO","description":"","price":99.9}"#))
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!((body["name"].clone(), body["price"].clone()), (json!("Keyboard PRO"), json!(99.9)));
}

#[tokio::test]
async fn updating_a_missing_product_returns_404() {
    let (status, body) = app().call(Method::PUT, "/api/products/99", Some(r#"{"name":"X","price":1}"#)).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body, json!({ "detail": "Product not found" }));
}

#[tokio::test]
async fn non_numeric_id_returns_400() {
    let (status, body) = app().call(Method::DELETE, "/api/products/abc", None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body, json!({ "detail": "The id must be an integer" }));
}

#[tokio::test]
async fn deletes_a_product_with_204_and_no_body() {
    let app = app();
    let (status, body) = app.call(Method::DELETE, "/api/products/2", None).await;
    assert_eq!((status, body), (StatusCode::NO_CONTENT, Value::Null));
    assert_eq!(app.repo.rows.lock().unwrap().iter().map(|r| r.id).collect::<Vec<_>>(), [1]);

    let (status, _) = app.call(Method::DELETE, "/api/products/2", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn postgres_down_returns_503() {
    let app = app_with(FakeRepo::down(), FakeSearch::default());
    let (status, body) = app.call(Method::GET, "/api/products", None).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(body["detail"].as_str().unwrap().starts_with("Database unavailable"));
}

// ------------------------------------------------------------------ Elasticsearch

#[tokio::test]
async fn searches_the_index_with_the_decoded_q() {
    let app = app();
    let (status, body) = app.call(Method::GET, "/api/search?q=monitor%2027%22%20%26%20caf%C3%A9", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body[0]["_cdc"]["op"], "snapshot");
    assert_eq!(*app.search.queries.lock().unwrap(), ["monitor 27\" & café"]);
}

#[tokio::test]
async fn search_without_q_uses_an_empty_string() {
    let app = app();
    let (status, _) = app.call(Method::GET, "/api/search", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(*app.search.queries.lock().unwrap(), [""]);
}

#[tokio::test]
async fn elasticsearch_down_returns_503() {
    let app = app_with(FakeRepo::default(), FakeSearch { down: true, ..Default::default() });
    let (status, body) = app.call(Method::GET, "/api/search?q=x", None).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body, json!({ "detail": "Elasticsearch unavailable: connection refused" }));
}

#[tokio::test]
async fn the_api_never_writes_to_elasticsearch() {
    // Create / edit / delete must not touch the index: that is the CDC pipeline's job
    let app = app();
    app.call(Method::POST, "/api/products", Some(r#"{"name":"X","price":1}"#)).await;
    app.call(Method::PUT, "/api/products/1", Some(r#"{"name":"Y","price":1}"#)).await;
    app.call(Method::DELETE, "/api/products/2", None).await;
    assert!(app.search.queries.lock().unwrap().is_empty());
}

#[tokio::test]
async fn health() {
    assert_eq!(app().call(Method::GET, "/api/health", None).await, (StatusCode::OK, json!({ "ok": true })));
}

#[tokio::test]
async fn unknown_route_returns_404() {
    assert_eq!(app().call(Method::GET, "/api/nada", None).await.0, StatusCode::NOT_FOUND);
}
