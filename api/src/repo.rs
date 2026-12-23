use async_trait::async_trait;
use sqlx::PgPool;

use crate::{
    error::ApiError,
    models::{Product, ProductIn},
};

/// Access to the `products` table (the source of truth).
#[async_trait]
pub trait ProductRepo: Send + Sync {
    async fn list(&self) -> Result<Vec<Product>, ApiError>;
    async fn create(&self, input: &ProductIn) -> Result<Product, ApiError>;
    /// `None` if it does not exist.
    async fn update(&self, id: i32, input: &ProductIn) -> Result<Option<Product>, ApiError>;
    /// `false` if it does not exist.
    async fn delete(&self, id: i32) -> Result<bool, ApiError>;
}

/// Returned columns. `price` is NUMERIC in Postgres: it is read as float8 to avoid carrying a
/// decimal type around. It is a macro so the queries can be composed with `concat!` at compile
/// time: sqlx 0.9 only accepts static SQL (`&'static str`), which rules out injection.
macro_rules! columns {
    () => {
        "id, name, description, price::float8 AS price, created_at, updated_at"
    };
}

const LIST_SQL: &str = concat!("SELECT ", columns!(), " FROM products ORDER BY id");
const INSERT_SQL: &str =
    concat!("INSERT INTO products (name, description, price) VALUES ($1, $2, $3) RETURNING ", columns!());
const UPDATE_SQL: &str = concat!(
    // updated_at is set by the products_set_updated_at trigger (postgres/initdb/02-schema.sql)
    "UPDATE products SET name = $1, description = $2, price = $3 ",
    "WHERE id = $4 RETURNING ",
    columns!()
);
const DELETE_SQL: &str = "DELETE FROM products WHERE id = $1";

/// The real implementation on top of a connection pool (connections are reused across requests).
pub struct PgProductRepo {
    pool: PgPool,
}

impl PgProductRepo {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }
}

#[async_trait]
impl ProductRepo for PgProductRepo {
    async fn list(&self) -> Result<Vec<Product>, ApiError> {
        Ok(sqlx::query_as(LIST_SQL).fetch_all(&self.pool).await?)
    }

    async fn create(&self, p: &ProductIn) -> Result<Product, ApiError> {
        Ok(sqlx::query_as(INSERT_SQL).bind(&p.name).bind(&p.description).bind(p.price).fetch_one(&self.pool).await?)
    }

    async fn update(&self, id: i32, p: &ProductIn) -> Result<Option<Product>, ApiError> {
        Ok(sqlx::query_as(UPDATE_SQL)
            .bind(&p.name)
            .bind(&p.description)
            .bind(p.price)
            .bind(id)
            .fetch_optional(&self.pool)
            .await?)
    }

    async fn delete(&self, id: i32) -> Result<bool, ApiError> {
        let res = sqlx::query(DELETE_SQL).bind(id).execute(&self.pool).await?;
        Ok(res.rows_affected() > 0)
    }
}
