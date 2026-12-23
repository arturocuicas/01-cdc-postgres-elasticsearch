//! Applies a batch of messages to Elasticsearch with retries and a DLQ.
//!
//! Error policy:
//!
//! | Failure                                            | What happens                                  |
//! |----------------------------------------------------|-----------------------------------------------|
//! | Message that cannot be decoded                     | Straight to the DLQ (retrying won't fix it)   |
//! | ES down / _bulk request with 5xx or 429            | Retry **without limit**, with backoff         |
//! | Whole _bulk request rejected (4xx)                 | The whole batch to the DLQ                    |
//! | Document with a permanent error (400, mapping...)  | Straight to the DLQ                           |
//! | Document with a transient error (429, 5xx)         | Retry up to `max_attempts`, then DLQ          |
//! | The DLQ itself fails                               | Retry without limit (it must not be lost)     |
//!
//! ES being down is not the messages' fault: sending them to the DLQ would drain the topic
//! into it. The partition is blocked and retried; the events wait safely in Kafka.
//!
//! Retries happen in-process and block the batch, instead of using "retry topics"
//! (retry-5s, retry-1m...): in CDC, per-row order matters, and an old event retried later
//! could overwrite a newer one for the same row.

use std::time::Instant;

use tokio::time::sleep;

use crate::{
    bulk,
    dlq::{DeadLetter, DeadLetterSink},
    es::{BulkError, Indexer, ItemResult},
    event::{Action, Decoded, Record, decode},
    retry::Backoff,
};

/// Summary of a batch (for logs and tests).
#[derive(Debug, Default, Clone, PartialEq)]
pub struct BatchReport {
    pub messages: usize,
    pub indexed: usize,
    pub deleted: usize,
    /// Tombstones and messages that need no action.
    pub skipped: usize,
    /// Events superseded by a later one for the same row within the batch.
    pub superseded: usize,
    pub dead_lettered: usize,
    /// Retries of the _bulk request (because of documents or ES being down).
    pub retries: u32,
}

pub struct Processor<I, D> {
    indexer: I,
    dlq: D,
    backoff: Backoff,
    max_attempts: u32,
}

/// An action still to apply, with the message it comes from.
struct Pending<'a> {
    record: &'a Record,
    action: Action,
    attempts: u32,
}

impl<I: Indexer, D: DeadLetterSink> Processor<I, D> {
    pub fn new(indexer: I, dlq: D, backoff: Backoff, max_attempts: u32) -> Self {
        Self { indexer, dlq, backoff, max_attempts: max_attempts.max(1) }
    }

    /// Processes the whole batch. On return, every message is applied to ES, deliberately
    /// skipped or stored in the DLQ: the offset can be committed.
    pub async fn process(&self, records: &[Record]) -> BatchReport {
        let mut report = BatchReport { messages: records.len(), ..Default::default() };
        let mut letters = Vec::new();

        // 1. Decode
        let mut actions = Vec::with_capacity(records.len());
        for (i, rec) in records.iter().enumerate() {
            match decode(rec) {
                Decoded::Apply(action) => actions.push((i, action)),
                Decoded::Skip(_) => report.skipped += 1,
                Decoded::Invalid(reason) => letters.push(DeadLetter { record: rec.clone(), reason, attempts: 0 }),
            }
        }

        // 2. Keep the last event of each row
        let total = actions.len();
        let mut pending: Vec<Pending> = bulk::dedupe(actions)
            .into_iter()
            .map(|(i, action)| Pending { record: &records[i], action, attempts: 0 })
            .collect();
        report.superseded = total - pending.len();

        // 3. Write to ES with retries
        let mut unavailable_streak = 0;
        while !pending.is_empty() {
            let refs: Vec<&Action> = pending.iter().map(|p| &p.action).collect();
            match self.indexer.bulk(&refs).await {
                Err(BulkError::Unavailable(e)) => {
                    unavailable_streak += 1;
                    report.retries += 1;
                    let delay = self.backoff.delay(unavailable_streak);
                    tracing::warn!(
                        attempt = unavailable_streak,
                        wait_ms = delay.as_millis() as u64,
                        "Elasticsearch unavailable, retrying the batch: {e}"
                    );
                    sleep(delay).await;
                }
                Err(BulkError::Rejected(e)) => {
                    tracing::error!("_bulk request rejected, {} documents to the DLQ: {e}", pending.len());
                    for p in pending.drain(..) {
                        letters.push(DeadLetter {
                            record: p.record.clone(),
                            reason: e.clone(),
                            attempts: p.attempts + 1,
                        });
                    }
                }
                Ok(results) => {
                    unavailable_streak = 0;
                    let mut retry = Vec::new();
                    for (mut p, result) in pending.drain(..).zip(results) {
                        p.attempts += 1;
                        match result {
                            ItemResult::Ok => match p.action {
                                Action::Index { .. } => report.indexed += 1,
                                Action::Delete { .. } => report.deleted += 1,
                            },
                            ItemResult::Permanent(reason) => {
                                letters.push(DeadLetter { record: p.record.clone(), reason, attempts: p.attempts })
                            }
                            ItemResult::Retryable(reason) if p.attempts >= self.max_attempts => {
                                letters.push(DeadLetter {
                                    record: p.record.clone(),
                                    reason: format!("{reason} (gave up after {} attempts)", p.attempts),
                                    attempts: p.attempts,
                                })
                            }
                            ItemResult::Retryable(_) => retry.push(p),
                        }
                    }
                    if let Some(attempt) = retry.iter().map(|p| p.attempts).max() {
                        report.retries += 1;
                        let delay = self.backoff.delay(attempt);
                        tracing::warn!(
                            documents = retry.len(),
                            attempt = attempt,
                            wait_ms = delay.as_millis() as u64,
                            "transient document errors, retrying them"
                        );
                        sleep(delay).await;
                    }
                    pending = retry;
                }
            }
        }

        // 4. DLQ: the offset cannot be committed until it is stored
        for letter in &letters {
            self.send_to_dlq(letter).await;
        }
        report.dead_lettered = letters.len();
        report
    }

    async fn send_to_dlq(&self, letter: &DeadLetter) {
        let rec = &letter.record;
        tracing::error!(
            partition = rec.partition,
            offset = rec.offset,
            attempts = letter.attempts,
            "message to the DLQ: {}",
            letter.reason
        );
        let mut attempt = 0;
        loop {
            match self.dlq.send(letter).await {
                Ok(()) => return,
                Err(e) => {
                    attempt += 1;
                    let delay = self.backoff.delay(attempt);
                    tracing::warn!(attempt = attempt, "could not write to the DLQ, retrying: {e}");
                    sleep(delay).await;
                }
            }
        }
    }
}

/// Processes the batch and logs a summary.
pub async fn process_and_log<I: Indexer, D: DeadLetterSink>(p: &Processor<I, D>, records: &[Record]) -> BatchReport {
    let started = Instant::now();
    let r = p.process(records).await;
    tracing::info!(
        messages = r.messages,
        indexed = r.indexed,
        deleted = r.deleted,
        skipped = r.skipped,
        superseded = r.superseded,
        dlq = r.dead_lettered,
        retries = r.retries,
        ms = started.elapsed().as_millis() as u64,
        "batch applied"
    );
    r
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::tests::{change, record};
    use async_trait::async_trait;
    use serde_json::json;
    use std::{collections::VecDeque, sync::Mutex, time::Duration};

    type Response = Box<dyn Fn(&[&Action]) -> Result<Vec<ItemResult>, BulkError> + Send>;

    /// Fake ES: returns the scripted responses in order and records each call.
    #[derive(Default)]
    struct FakeEs {
        responses: Mutex<VecDeque<Response>>,
        calls: Mutex<Vec<Vec<String>>>,
    }

    impl FakeEs {
        fn then(self, f: impl Fn(&[&Action]) -> Result<Vec<ItemResult>, BulkError> + Send + 'static) -> Self {
            self.responses.lock().unwrap().push_back(Box::new(f));
            self
        }
        fn calls(&self) -> Vec<Vec<String>> {
            self.calls.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl Indexer for &FakeEs {
        async fn bulk(&self, actions: &[&Action]) -> Result<Vec<ItemResult>, BulkError> {
            self.calls.lock().unwrap().push(actions.iter().map(|a| a.id().to_string()).collect());
            // No scripted responses left: everything OK
            match self.responses.lock().unwrap().pop_front() {
                Some(f) => f(actions),
                None => Ok(vec![ItemResult::Ok; actions.len()]),
            }
        }
    }

    #[derive(Default)]
    struct FakeDlq {
        sent: Mutex<Vec<DeadLetter>>,
        failures_left: Mutex<u32>,
    }

    #[async_trait]
    impl DeadLetterSink for &FakeDlq {
        async fn send(&self, letter: &DeadLetter) -> Result<(), String> {
            let mut left = self.failures_left.lock().unwrap();
            if *left > 0 {
                *left -= 1;
                return Err("broker down".into());
            }
            self.sent.lock().unwrap().push(letter.clone());
            Ok(())
        }
    }

    fn processor<'a>(es: &'a FakeEs, dlq: &'a FakeDlq) -> Processor<&'a FakeEs, &'a FakeDlq> {
        Processor::new(es, dlq, Backoff::new(Duration::from_millis(100), Duration::from_secs(5)), 3)
    }

    fn events(ops: &[(&str, i64)]) -> Vec<Record> {
        ops.iter()
            .enumerate()
            .map(|(i, (op, id))| record(i as i64, Some(json!({ "id": id })), Some(change(op, *id, "x"))))
            .collect()
    }

    /// Result per id: "ok", "retry" or "fatal".
    fn by_id(
        spec: &'static [(&'static str, &'static str)],
    ) -> impl Fn(&[&Action]) -> Result<Vec<ItemResult>, BulkError> {
        move |actions| {
            Ok(actions
                .iter()
                .map(|a| match spec.iter().find(|(id, _)| *id == a.id()).map(|(_, r)| *r) {
                    Some("retry") => ItemResult::Retryable("HTTP 429".into()),
                    Some("fatal") => ItemResult::Permanent("HTTP 400 mapper_parsing_exception".into()),
                    _ => ItemResult::Ok,
                })
                .collect())
        }
    }

    #[tokio::test(start_paused = true)]
    async fn healthy_batch_in_a_single_request() {
        let (es, dlq) = (FakeEs::default(), FakeDlq::default());
        let r = processor(&es, &dlq).process(&events(&[("r", 1), ("c", 2), ("d", 3)])).await;
        assert_eq!(es.calls(), [["1", "2", "3"]]);
        assert_eq!((r.indexed, r.deleted, r.dead_lettered, r.retries), (2, 1, 0, 0));
    }

    #[tokio::test(start_paused = true)]
    async fn dedupes_by_row_before_writing() {
        let (es, dlq) = (FakeEs::default(), FakeDlq::default());
        let mut recs = events(&[("c", 1), ("u", 1), ("u", 2), ("d", 1)]);
        recs.push(record(9, Some(json!({ "id": 1 })), None)); // tombstone
        let r = processor(&es, &dlq).process(&recs).await;
        assert_eq!(es.calls(), [["2", "1"]]);
        assert_eq!((r.indexed, r.deleted, r.superseded, r.skipped), (1, 1, 2, 1));
    }

    #[tokio::test(start_paused = true)]
    async fn invalid_message_goes_to_dlq_without_touching_es() {
        let (es, dlq) = (FakeEs::default(), FakeDlq::default());
        let bad = Record { payload: Some(b"{broken".to_vec()), ..record(5, None, None) };
        let r = processor(&es, &dlq).process(std::slice::from_ref(&bad)).await;
        assert!(es.calls().is_empty());
        let sent = dlq.sent.lock().unwrap();
        assert_eq!((sent[0].record.clone(), sent[0].attempts), (bad, 0));
        assert!(sent[0].reason.starts_with("invalid JSON"));
        assert_eq!(r.dead_lettered, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn permanent_document_error_goes_straight_to_dlq() {
        let (es, dlq) = (FakeEs::default().then(by_id(&[("2", "fatal")])), FakeDlq::default());
        let r = processor(&es, &dlq).process(&events(&[("c", 1), ("c", 2), ("c", 3)])).await;
        assert_eq!(es.calls().len(), 1, "no retry");
        let sent = dlq.sent.lock().unwrap();
        assert_eq!((sent.len(), sent[0].record.offset, sent[0].attempts), (1, 1, 1));
        assert_eq!((r.indexed, r.dead_lettered), (2, 1));
    }

    #[tokio::test(start_paused = true)]
    async fn transient_error_retries_only_that_document_with_backoff() {
        let es = FakeEs::default().then(by_id(&[("2", "retry")])).then(by_id(&[("2", "retry")]));
        let dlq = FakeDlq::default();
        let started = tokio::time::Instant::now();
        let r = processor(&es, &dlq).process(&events(&[("c", 1), ("c", 2)])).await;

        assert_eq!(es.calls(), vec![vec!["1", "2"], vec!["2"], vec!["2"]]);
        assert!(dlq.sent.lock().unwrap().is_empty());
        assert_eq!((r.indexed, r.retries), (2, 2));
        // Jittered waits: attempt 1 in [50, 100] ms, attempt 2 in [100, 200] ms
        let waited = started.elapsed();
        assert!(waited >= Duration::from_millis(150) && waited <= Duration::from_millis(300), "{waited:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn exhausted_attempts_go_to_dlq() {
        let es = FakeEs::default()
            .then(by_id(&[("1", "retry")]))
            .then(by_id(&[("1", "retry")]))
            .then(by_id(&[("1", "retry")]));
        let dlq = FakeDlq::default();
        let r = processor(&es, &dlq).process(&events(&[("u", 1)])).await;

        assert_eq!(es.calls().len(), 3, "max_attempts = 3");
        let sent = dlq.sent.lock().unwrap();
        assert_eq!(sent[0].attempts, 3);
        assert!(sent[0].reason.contains("gave up after 3 attempts"), "{}", sent[0].reason);
        assert_eq!(r.dead_lettered, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn es_down_retries_without_limit_and_without_dlq() {
        let mut es = FakeEs::default();
        for _ in 0..10 {
            es = es.then(|_| Err(BulkError::Unavailable("connection refused".into())));
        }
        let dlq = FakeDlq::default();
        let started = tokio::time::Instant::now();
        let r = processor(&es, &dlq).process(&events(&[("c", 1)])).await;

        assert_eq!(es.calls().len(), 11, "10 failures (more than max_attempts), then OK");
        assert!(dlq.sent.lock().unwrap().is_empty(), "ES being down is not the message's fault");
        assert_eq!((r.indexed, r.retries), (1, 10));
        // The backoff reaches the max (5 s) and stays there
        assert!(started.elapsed() >= Duration::from_secs(15), "{:?}", started.elapsed());
    }

    #[tokio::test(start_paused = true)]
    async fn whole_rejected_request_goes_to_dlq() {
        let es = FakeEs::default().then(|_| Err(BulkError::Rejected("HTTP 400".into())));
        let dlq = FakeDlq::default();
        let r = processor(&es, &dlq).process(&events(&[("c", 1), ("c", 2)])).await;
        assert_eq!(es.calls().len(), 1);
        assert_eq!(r.dead_lettered, 2);
    }

    #[tokio::test(start_paused = true)]
    async fn failing_dlq_is_retried_until_stored() {
        let es = FakeEs::default().then(by_id(&[("1", "fatal")]));
        let dlq = FakeDlq { failures_left: Mutex::new(4), ..Default::default() };
        processor(&es, &dlq).process(&events(&[("c", 1)])).await;
        assert_eq!(dlq.sent.lock().unwrap().len(), 1);
        assert_eq!(*dlq.failures_left.lock().unwrap(), 0);
    }
}
