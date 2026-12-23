use serde_json::{Map, Value};

/// A Kafka message, already copied (independent of rdkafka, so it can be tested without Kafka).
#[derive(Debug, Clone, PartialEq)]
pub struct Record {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub key: Option<Vec<u8>>,
    pub payload: Option<Vec<u8>>,
}

/// CDC metadata stored in the document (`_cdc`) so the front can show it.
#[derive(Debug, Clone, PartialEq)]
pub struct CdcMeta {
    pub op: &'static str,
    pub lsn: Option<i64>,
    pub source_ts_ms: Option<i64>,
    pub kafka_offset: i64,
}

/// What to do in Elasticsearch with an event.
#[derive(Debug, Clone, PartialEq)]
pub enum Action {
    /// r / c / u: index the "after" row (idempotent upsert with `_id` = id).
    Index { id: String, doc: Map<String, Value>, cdc: CdcMeta },
    /// d: delete the document.
    Delete { id: String },
}

impl Action {
    pub fn id(&self) -> &str {
        match self {
            Self::Index { id, .. } | Self::Delete { id } => id,
        }
    }
}

/// Result of decoding a message.
#[derive(Debug, Clone, PartialEq)]
pub enum Decoded {
    Apply(Action),
    /// A message that needs nothing (e.g. a tombstone).
    Skip(&'static str),
    /// A message that can never be applied: it goes to the DLQ.
    Invalid(String),
}

/// Decodes a Debezium event (schemaless JSON):
///
/// ```json
/// { "before": {...}|null, "after": {...}|null, "op": "r|c|u|d",
///   "source": { "lsn": 123, "ts_ms": 1733790000000, ... }, "ts_ms": ... }
/// ```
pub fn decode(rec: &Record) -> Decoded {
    // Tombstone (null value) after a delete: only used for topic compaction
    let Some(payload) = &rec.payload else { return Decoded::Skip("tombstone") };

    let event: Value = match serde_json::from_slice(payload) {
        Ok(v @ Value::Object(_)) => v,
        Ok(_) => return Decoded::Invalid("the event is not a JSON object".into()),
        Err(e) => return Decoded::Invalid(format!("invalid JSON: {e}")),
    };
    let op = event["op"].as_str().unwrap_or_default();
    let source = &event["source"];

    match op {
        "r" | "c" | "u" => {
            let Some(after) = event["after"].as_object() else {
                return Decoded::Invalid(format!("op '{op}' without 'after'"));
            };
            let Some(id) = id_of(after.get("id")) else {
                return Decoded::Invalid("'after' without 'id'".into());
            };
            let cdc = CdcMeta {
                op: match op {
                    "r" => "snapshot",
                    "c" => "insert",
                    _ => "update",
                },
                lsn: source["lsn"].as_i64(),
                source_ts_ms: source["ts_ms"].as_i64(),
                kafka_offset: rec.offset,
            };
            Decoded::Apply(Action::Index { id, doc: after.clone(), cdc })
        }
        "d" => {
            // With REPLICA IDENTITY FULL "before" is complete; otherwise use the message key
            let id = id_of(event["before"].get("id")).or_else(|| key_id(rec));
            match id {
                Some(id) => Decoded::Apply(Action::Delete { id }),
                None => Decoded::Invalid("delete without an id in 'before' or in the key".into()),
            }
        }
        "" => Decoded::Invalid("event without 'op'".into()),
        other => Decoded::Invalid(format!("unsupported op: '{other}'")),
    }
}

fn id_of(v: Option<&Value>) -> Option<String> {
    match v? {
        Value::Number(n) => Some(n.to_string()),
        Value::String(s) if !s.is_empty() => Some(s.clone()),
        _ => None,
    }
}

/// Id from the message key (`{"id": 1}`).
fn key_id(rec: &Record) -> Option<String> {
    let key: Value = serde_json::from_slice(rec.key.as_deref()?).ok()?;
    id_of(key.get("id"))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use serde_json::json;

    pub fn record(offset: i64, key: Option<Value>, payload: Option<Value>) -> Record {
        Record {
            topic: "cdc.public.products".into(),
            partition: 0,
            offset,
            key: key.map(|k| k.to_string().into_bytes()),
            payload: payload.map(|p| p.to_string().into_bytes()),
        }
    }

    pub fn change(op: &str, id: i64, name: &str) -> Value {
        let row = json!({ "id": id, "name": name, "description": "", "price": 1.5 });
        let (before, after) = match op {
            "d" => (row, Value::Null),
            "r" | "c" => (Value::Null, row),
            _ => (row.clone(), row),
        };
        json!({ "before": before, "after": after, "op": op, "source": { "lsn": 100, "ts_ms": 1_000 }, "ts_ms": 1_010 })
    }

    fn decode_json(payload: Value) -> Decoded {
        decode(&record(7, Some(json!({ "id": 1 })), Some(payload)))
    }

    #[test]
    fn snapshot_insert_and_update_index_after() {
        for (op, name) in [("r", "snapshot"), ("c", "insert"), ("u", "update")] {
            let Decoded::Apply(Action::Index { id, doc, cdc }) = decode_json(change(op, 1, "Keyboard")) else {
                panic!("{op}")
            };
            assert_eq!(id, "1");
            assert_eq!(doc["name"], "Keyboard");
            assert_eq!(cdc, CdcMeta { op: name, lsn: Some(100), source_ts_ms: Some(1_000), kafka_offset: 7 });
        }
    }

    #[test]
    fn delete_uses_before_or_the_key() {
        assert_eq!(decode_json(change("d", 3, "x")), Decoded::Apply(Action::Delete { id: "3".into() }));
        // Without REPLICA IDENTITY FULL, before may be empty: the message key is used
        let ev = json!({ "before": null, "after": null, "op": "d", "source": {} });
        assert_eq!(decode_json(ev), Decoded::Apply(Action::Delete { id: "1".into() }));
    }

    #[test]
    fn tombstone_is_skipped() {
        assert_eq!(decode(&record(1, Some(json!({ "id": 1 })), None)), Decoded::Skip("tombstone"));
    }

    #[test]
    fn invalid_messages() {
        let bad = |rec: Record| matches!(decode(&rec), Decoded::Invalid(_));
        let raw = |bytes: &[u8]| Record { payload: Some(bytes.to_vec()), ..record(1, None, None) };
        assert!(bad(raw(b"{not json")));
        assert!(bad(raw(b"[1,2]")));
        assert!(bad(record(1, None, Some(json!({ "op": "c", "after": null })))));
        assert!(bad(record(1, None, Some(json!({ "op": "c", "after": { "name": "no id" } })))));
        assert!(bad(record(1, None, Some(json!({ "op": "d", "before": null })))));
        assert!(bad(record(1, None, Some(json!({ "after": { "id": 1 } })))));
        assert_eq!(
            decode(&record(1, None, Some(json!({ "op": "t" })))),
            Decoded::Invalid("unsupported op: 't'".into())
        );
    }
}
