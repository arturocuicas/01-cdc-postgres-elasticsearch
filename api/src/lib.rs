//! API for sub-project 01.
//!
//! - Writes (create / edit / delete) and "source of truth" reads -> Postgres
//! - Search reads (view materialized through CDC)                 -> Elasticsearch
//!
//! The API NEVER writes to Elasticsearch: the CDC pipeline does that
//! (Postgres -> Debezium -> Kafka -> es-sink). That is how eventual consistency shows up.
//!
//! Postgres and Elasticsearch sit behind the [`repo::ProductRepo`] and
//! [`search::SearchIndex`] traits, so the handlers can be tested without infrastructure.

pub mod config;
pub mod error;
pub mod extract;
pub mod models;
pub mod repo;
pub mod routes;
pub mod search;

pub use routes::{AppState, router};
