//! es-sink: consumes Debezium CDC events from Kafka and applies them to Elasticsearch.
//!
//! Flow of each batch:
//!
//! ```text
//! Kafka ──► batch (up to N messages or T ms) ──► decode ──► dedupe by id
//!       ──► _bulk to ES (retries with backoff) ──► unrecoverable to DLQ ──► commit offsets
//! ```
//!
//! Guarantee: at-least-once. The offset is only committed once every message in the batch is
//! applied to Elasticsearch or stored in the DLQ. Reprocessing is harmless: the document
//! `_id` is the Postgres id (idempotent).

pub mod bulk;
pub mod config;
pub mod dlq;
pub mod es;
pub mod event;
pub mod kafka;
pub mod processor;
pub mod retry;
