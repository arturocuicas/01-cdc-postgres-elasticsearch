use std::env;

/// Configuration from environment variables.
#[derive(Debug, Clone)]
pub struct Config {
    pub database_url: String,
    pub es_url: String,
    pub es_index: String,
    pub bind_addr: String,
}

impl Config {
    pub fn from_env() -> Self {
        let var = |k: &str, default: &str| env::var(k).unwrap_or_else(|_| default.to_string());
        Self {
            database_url: var("DATABASE_URL", "postgresql://app:app@localhost:5432/catalog"),
            es_url: var("ES_URL", "http://localhost:9200"),
            es_index: var("ES_INDEX", "products"),
            bind_addr: var("BIND_ADDR", "0.0.0.0:8000"),
        }
    }
}
