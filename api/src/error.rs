use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde_json::json;

use crate::models::FieldError;

/// API errors. Serialized as `{"detail": ...}` (FastAPI format).
#[derive(Debug, thiserror::Error)]
pub enum ApiError {
    #[error("{0}")]
    NotFound(&'static str),
    #[error("{0}")]
    BadRequest(String),
    #[error("{0}")]
    Unprocessable(String),
    #[error("invalid data")]
    Validation(Vec<FieldError>),
    #[error("Database unavailable: {0}")]
    DatabaseUnavailable(String),
    #[error("Database error: {0}")]
    Database(String),
    #[error("Elasticsearch unavailable: {0}")]
    SearchUnavailable(String),
    #[error("Elasticsearch error: {0}")]
    Search(String),
}

impl ApiError {
    pub fn status(&self) -> StatusCode {
        match self {
            Self::NotFound(_) => StatusCode::NOT_FOUND,
            Self::BadRequest(_) => StatusCode::BAD_REQUEST,
            Self::Unprocessable(_) | Self::Validation(_) => StatusCode::UNPROCESSABLE_ENTITY,
            Self::DatabaseUnavailable(_) | Self::SearchUnavailable(_) => StatusCode::SERVICE_UNAVAILABLE,
            Self::Database(_) => StatusCode::INTERNAL_SERVER_ERROR,
            Self::Search(_) => StatusCode::BAD_GATEWAY,
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let status = self.status();
        if status.is_server_error() {
            tracing::error!(%status, error = %self);
        }
        let body = match self {
            Self::Validation(errors) => json!({ "detail": errors }),
            other => json!({ "detail": other.to_string() }),
        };
        (status, Json(body)).into_response()
    }
}

/// Postgres SQLSTATEs caused by the submitted data.
const CHECK_VIOLATION: &str = "23514";
const NUMERIC_OUT_OF_RANGE: &str = "22003";

impl From<sqlx::Error> for ApiError {
    fn from(e: sqlx::Error) -> Self {
        match e {
            // Problems talking to Postgres: the client can retry
            sqlx::Error::Io(_) | sqlx::Error::PoolTimedOut | sqlx::Error::PoolClosed => {
                Self::DatabaseUnavailable(e.to_string())
            }
            // The row violates a table constraint (CHECK, NUMERIC range...): a client error,
            // not a server one. The API validates first, but the database has the last word.
            sqlx::Error::Database(ref db)
                if matches!(db.code().as_deref(), Some(CHECK_VIOLATION | NUMERIC_OUT_OF_RANGE)) =>
            {
                Self::Unprocessable(db.message().to_string())
            }
            _ => Self::Database(e.to_string()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::BodyExt;

    async fn render(err: ApiError) -> (StatusCode, serde_json::Value) {
        let res = err.into_response();
        let status = res.status();
        let bytes = res.into_body().collect().await.unwrap().to_bytes();
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    #[tokio::test]
    async fn not_found_uses_a_text_detail() {
        let (status, body) = render(ApiError::NotFound("Product not found")).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body, json!({ "detail": "Product not found" }));
    }

    #[tokio::test]
    async fn validation_uses_the_fastapi_error_list() {
        let err = ApiError::Validation(vec![FieldError {
            loc: vec!["body".into(), "price".into()],
            msg: "too big".into(),
            kind: "less_than".into(),
        }]);
        let (status, body) = render(err).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(body, json!({ "detail": [{ "loc": ["body", "price"], "msg": "too big", "type": "less_than" }] }));
    }

    #[tokio::test]
    async fn infrastructure_errors() {
        assert_eq!(render(ApiError::SearchUnavailable("x".into())).await.0, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(render(ApiError::Search("x".into())).await.0, StatusCode::BAD_GATEWAY);
        assert_eq!(render(ApiError::from(sqlx::Error::PoolTimedOut)).await.0, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(render(ApiError::from(sqlx::Error::RowNotFound)).await.0, StatusCode::INTERNAL_SERVER_ERROR);
    }
}
