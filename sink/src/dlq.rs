use async_trait::async_trait;

use crate::event::Record;

/// A message that could not be applied and is set aside in the DLQ (dead letter queue).
#[derive(Debug, Clone, PartialEq)]
pub struct DeadLetter {
    /// The original message, as is (same key and value).
    pub record: Record,
    pub reason: String,
    /// Write attempts to Elasticsearch (0 if it could not even be decoded).
    pub attempts: u32,
}

#[async_trait]
pub trait DeadLetterSink: Send + Sync {
    /// Must return Ok only once the message is durably stored.
    async fn send(&self, letter: &DeadLetter) -> Result<(), String>;
}
