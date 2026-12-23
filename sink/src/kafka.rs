//! Kafka integration: batch consumer, DLQ producer and main loop.

use std::{collections::HashMap, future::Future, time::Duration};

use async_trait::async_trait;
use rdkafka::{
    ClientConfig, Message, Offset, TopicPartitionList,
    consumer::{CommitMode, Consumer, StreamConsumer},
    error::KafkaError,
    message::{BorrowedMessage, Header, OwnedHeaders},
    producer::{FutureProducer, FutureRecord},
};
use tokio::time::{Instant, sleep, timeout_at};

use crate::{
    config::Config,
    dlq::{DeadLetter, DeadLetterSink},
    es::EsClient,
    event::Record,
    processor::{Processor, process_and_log},
};

pub fn consumer(cfg: &Config) -> Result<StreamConsumer, KafkaError> {
    ClientConfig::new()
        .set("bootstrap.servers", &cfg.kafka_bootstrap)
        .set("group.id", &cfg.kafka_group)
        // Kafka 4 group protocol (KIP-848): the broker coordinates assignments, and rebalances
        // are incremental and much faster than with the classic protocol.
        .set("group.protocol", "consumer")
        // The first time (no group offsets) the topic is read from the beginning
        .set("auto.offset.reset", "earliest")
        // Manual commit, only once the batch is in ES or in the DLQ (at-least-once)
        .set("enable.auto.commit", "false")
        .create()
}

pub fn producer(cfg: &Config) -> Result<FutureProducer, KafkaError> {
    ClientConfig::new()
        .set("bootstrap.servers", &cfg.kafka_bootstrap)
        // No duplicates in the DLQ from the producer's internal retries
        .set("enable.idempotence", "true")
        .set("acks", "all")
        .create()
}

/// Copies a Kafka message into our own [`Record`] (independent of rdkafka).
fn to_record(m: &BorrowedMessage<'_>) -> Record {
    Record {
        topic: m.topic().to_string(),
        partition: m.partition(),
        offset: m.offset(),
        key: m.key().map(<[u8]>::to_vec),
        payload: m.payload().map(<[u8]>::to_vec),
    }
}

/// Waits for the first message, then collects more until `max_size` or `max_wait`.
/// With little traffic latency stays low (a 1-message batch leaves right after `max_wait`),
/// and with heavy traffic `_bulk` is used with large batches.
pub async fn next_batch(consumer: &StreamConsumer, max_size: usize, max_wait: Duration) -> Vec<Record> {
    let mut batch = Vec::with_capacity(max_size);
    loop {
        match consumer.recv().await {
            Ok(m) => {
                batch.push(to_record(&m));
                break;
            }
            Err(e) => {
                tracing::warn!("Kafka error: {e}");
                sleep(Duration::from_secs(1)).await;
            }
        }
    }
    let deadline = Instant::now() + max_wait;
    while batch.len() < max_size {
        match timeout_at(deadline, consumer.recv()).await {
            Ok(Ok(m)) => batch.push(to_record(&m)),
            Ok(Err(e)) => tracing::warn!("Kafka error: {e}"),
            Err(_) => break, // the batch time is up
        }
    }
    batch
}

/// Offsets to commit: the one after the last processed message of each partition.
pub fn commit_list(records: &[Record]) -> TopicPartitionList {
    let mut next: HashMap<(&str, i32), i64> = HashMap::new();
    for r in records {
        let e = next.entry((&r.topic, r.partition)).or_insert(0);
        *e = (*e).max(r.offset + 1);
    }
    let mut tpl = TopicPartitionList::new();
    for ((topic, partition), offset) in next {
        tpl.add_partition_offset(topic, partition, Offset::Offset(offset)).expect("valid offset");
    }
    tpl
}

/// DLQ in a Kafka topic: the same message (key and value) + headers with the reason.
pub struct KafkaDlq {
    producer: FutureProducer,
    topic: String,
}

impl KafkaDlq {
    pub fn new(producer: FutureProducer, topic: impl Into<String>) -> Self {
        Self { producer, topic: topic.into() }
    }
}

#[async_trait]
impl DeadLetterSink for KafkaDlq {
    async fn send(&self, letter: &DeadLetter) -> Result<(), String> {
        let r = &letter.record;
        let (partition, offset, attempts) =
            (r.partition.to_string(), r.offset.to_string(), letter.attempts.to_string());
        let headers = OwnedHeaders::new()
            .insert(Header { key: "dlq.reason", value: Some(&letter.reason) })
            .insert(Header { key: "dlq.attempts", value: Some(&attempts) })
            .insert(Header { key: "dlq.source.topic", value: Some(&r.topic) })
            .insert(Header { key: "dlq.source.partition", value: Some(&partition) })
            .insert(Header { key: "dlq.source.offset", value: Some(&offset) });
        let mut record: FutureRecord<'_, [u8], [u8]> = FutureRecord::to(&self.topic).headers(headers);
        if let Some(k) = &r.key {
            record = record.key(k.as_slice());
        }
        if let Some(p) = &r.payload {
            record = record.payload(p.as_slice());
        }
        // Wait for the broker acknowledgment (acks=all): only then is the message safe
        self.producer.send(record, Duration::from_secs(10)).await.map(|_| ()).map_err(|(e, _)| e.to_string())
    }
}

/// Main loop: until `shutdown` completes, processes batches and commits their offsets.
/// A started batch is always finished before exiting. If ES is down at that moment, the batch
/// keeps retrying and Docker eventually kills the process after its timeout: that is fine,
/// the offset was not committed and the batch will be reprocessed (at-least-once, idempotent).
pub async fn run(cfg: Config, shutdown: impl Future<Output = ()>) -> Result<(), KafkaError> {
    let es = EsClient::new(&cfg.es_url, &cfg.es_index);
    tokio::pin!(shutdown);

    // The alias with its mapping (created by es-init) must exist before the first _bulk.
    let mut attempt = 0;
    loop {
        tokio::select! {
            _ = &mut shutdown => return Ok(()),
            res = es.ensure_index() => match res {
                Ok(()) => {
                    tracing::info!(index = %cfg.es_index, "index ready");
                    break;
                }
                Err(e) => {
                    attempt += 1;
                    tracing::warn!(attempt = attempt, "waiting for Elasticsearch: {e}");
                    tokio::select! {
                        _ = &mut shutdown => return Ok(()),
                        _ = sleep(cfg.backoff.delay(attempt)) => {}
                    }
                }
            }
        }
    }

    let consumer = consumer(&cfg)?;
    consumer.subscribe(&[&cfg.kafka_topic])?;
    let dlq = KafkaDlq::new(producer(&cfg)?, &cfg.dlq_topic);
    let processor = Processor::new(es, dlq, cfg.backoff, cfg.max_attempts);
    tracing::info!(topic = %cfg.kafka_topic, group = %cfg.kafka_group, dlq = %cfg.dlq_topic, "consuming");

    loop {
        let batch = tokio::select! {
            _ = &mut shutdown => break,
            batch = next_batch(&consumer, cfg.batch_max_size, cfg.batch_max_wait) => batch,
        };
        process_and_log(&processor, &batch).await;
        if let Err(e) = consumer.commit(&commit_list(&batch), CommitMode::Sync) {
            // If it fails (e.g. a rebalance), the batch will be reprocessed: it is idempotent
            tracing::warn!("could not commit the offset, the batch will be reprocessed: {e}");
        }
    }

    tracing::info!("leaving the consumer group");
    drop(consumer); // closes the consumer and leaves the group immediately
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rec(partition: i32, offset: i64) -> Record {
        Record { topic: "t".into(), partition, offset, key: None, payload: None }
    }

    #[test]
    fn commit_list_commits_the_next_offset_of_each_partition() {
        let tpl = commit_list(&[rec(0, 5), rec(1, 2), rec(0, 7), rec(0, 6)]);
        let mut got: Vec<_> = tpl.elements().iter().map(|e| (e.partition(), e.offset())).collect();
        got.sort_by_key(|(p, _)| *p);
        assert_eq!(got, [(0, Offset::Offset(8)), (1, Offset::Offset(3))]);
    }
}
