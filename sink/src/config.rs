use std::{env, time::Duration};

use crate::retry::Backoff;

/// Configuration from environment variables.
#[derive(Debug, Clone)]
pub struct Config {
    pub kafka_bootstrap: String,
    pub kafka_topic: String,
    pub kafka_group: String,
    pub dlq_topic: String,
    pub es_url: String,
    pub es_index: String,
    /// Maximum messages per batch (and per _bulk request).
    pub batch_max_size: usize,
    /// How long to wait to fill a batch after receiving its first message.
    pub batch_max_wait: Duration,
    /// Attempts per document on transient document errors before it goes to the DLQ.
    pub max_attempts: u32,
    pub backoff: Backoff,
}

impl Config {
    pub fn from_env() -> Self {
        let var = |k: &str, default: &str| env::var(k).unwrap_or_else(|_| default.to_string());
        let num = |k: &str, default: u64| env::var(k).ok().and_then(|v| v.parse().ok()).unwrap_or(default);
        let topic = var("KAFKA_TOPIC", "cdc.public.products");
        Self {
            kafka_bootstrap: var("KAFKA_BOOTSTRAP", "localhost:29092"),
            dlq_topic: var("DLQ_TOPIC", &format!("{topic}.dlq")),
            kafka_topic: topic,
            kafka_group: var("KAFKA_GROUP", "es-sink"),
            es_url: var("ES_URL", "http://localhost:9200"),
            es_index: var("ES_INDEX", "products"),
            batch_max_size: num("BATCH_MAX_SIZE", 500) as usize,
            batch_max_wait: Duration::from_millis(num("BATCH_MAX_WAIT_MS", 100)),
            max_attempts: num("RETRY_MAX_ATTEMPTS", 5) as u32,
            backoff: Backoff::new(
                Duration::from_millis(num("RETRY_INITIAL_MS", 200)),
                Duration::from_millis(num("RETRY_MAX_MS", 10_000)),
            ),
        }
    }
}
