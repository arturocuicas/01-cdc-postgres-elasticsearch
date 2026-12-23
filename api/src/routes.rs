use std::sync::Arc;

use axum::{
    Json, Router,
    extract::{Query, State},
    http::StatusCode,
    routing::get,
};
use serde::Deserialize;
use serde_json::{Value, json};
use tower_http::trace::TraceLayer;

use crate::{
    error::ApiError,
    extract::{ProductId, ValidJson},
    models::{Product, ProductIn},
    repo::ProductRepo,
    search::SearchIndex,
};

const NOT_FOUND: &str = "Product not found";

#[derive(Clone)]
pub struct AppState {
    pub products: Arc<dyn ProductRepo>,
    pub search: Arc<dyn SearchIndex>,
}

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/api/products", get(list_products).post(create_product))
        .route("/api/products/{id}", axum::routing::put(update_product).delete(delete_product))
        .route("/api/search", get(search))
        .route("/api/health", get(health))
        // 5xx errors are already logged in ApiError::into_response (with the error detail)
        .layer(TraceLayer::new_for_http().on_failure(()))
        .with_state(state)
}

// ------------------------------------------------------------------ Postgres

async fn list_products(State(s): State<AppState>) -> Result<Json<Vec<Product>>, ApiError> {
    Ok(Json(s.products.list().await?))
}

async fn create_product(
    State(s): State<AppState>,
    ValidJson(input): ValidJson<ProductIn>,
) -> Result<(StatusCode, Json<Product>), ApiError> {
    let product = s.products.create(&input.normalized()).await?;
    Ok((StatusCode::CREATED, Json(product)))
}

async fn update_product(
    State(s): State<AppState>,
    ProductId(id): ProductId,
    ValidJson(input): ValidJson<ProductIn>,
) -> Result<Json<Product>, ApiError> {
    s.products.update(id, &input.normalized()).await?.map(Json).ok_or(ApiError::NotFound(NOT_FOUND))
}

async fn delete_product(State(s): State<AppState>, ProductId(id): ProductId) -> Result<StatusCode, ApiError> {
    if s.products.delete(id).await? { Ok(StatusCode::NO_CONTENT) } else { Err(ApiError::NotFound(NOT_FOUND)) }
}

// ------------------------------------------------------------------ Elasticsearch

#[derive(Deserialize)]
struct SearchParams {
    #[serde(default)]
    q: String,
}

async fn search(State(s): State<AppState>, Query(p): Query<SearchParams>) -> Result<Json<Vec<Value>>, ApiError> {
    Ok(Json(s.search.search(&p.q).await?))
}

async fn health() -> Json<Value> {
    Json(json!({ "ok": true }))
}
