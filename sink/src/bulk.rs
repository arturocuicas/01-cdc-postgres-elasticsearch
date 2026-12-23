//! Building `_bulk` requests.

use std::collections::HashMap;

use serde_json::{Value, json};

use crate::event::Action;

/// Keeps only the last action for each id, in the order of that last occurrence.
///
/// Within a batch, the events of a row arrive in order (same key, same partition): the last
/// one reflects the final state and the earlier ones can be dropped. After a
/// `docker compose stop es-sink` with many edits piled up, this saves many writes.
/// Returns `(original index, action)`.
pub fn dedupe(actions: Vec<(usize, Action)>) -> Vec<(usize, Action)> {
    let mut last: HashMap<String, usize> = HashMap::with_capacity(actions.len());
    for (pos, (_, a)) in actions.iter().enumerate() {
        last.insert(a.id().to_string(), pos);
    }
    actions.into_iter().enumerate().filter(|(pos, (_, a))| last[a.id()] == *pos).map(|(_, x)| x).collect()
}

/// NDJSON body for `_bulk`: an action line and, for an index, another with the document.
/// `now_ms` is stored as `_cdc.indexed_at_ms` (the front uses it to compute the lag).
pub fn render(index: &str, actions: &[&Action], now_ms: i64) -> String {
    let mut body = String::with_capacity(actions.len() * 256);
    for action in actions {
        match action {
            Action::Index { id, doc, cdc } => {
                let mut doc = doc.clone();
                doc.insert(
                    "_cdc".into(),
                    json!({
                        "op": cdc.op,
                        "lsn": cdc.lsn,
                        "source_ts_ms": cdc.source_ts_ms,
                        "indexed_at_ms": now_ms,
                        "kafka_offset": cdc.kafka_offset,
                    }),
                );
                push_line(&mut body, &json!({ "index": { "_index": index, "_id": id } }));
                push_line(&mut body, &Value::Object(doc));
            }
            Action::Delete { id } => push_line(&mut body, &json!({ "delete": { "_index": index, "_id": id } })),
        }
    }
    body
}

fn push_line(body: &mut String, v: &Value) {
    body.push_str(&v.to_string());
    body.push('\n');
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::CdcMeta;
    use serde_json::Map;

    fn index(id: &str, name: &str) -> Action {
        let mut doc = Map::new();
        doc.insert("id".into(), json!(id.parse::<i64>().unwrap()));
        doc.insert("name".into(), json!(name));
        Action::Index {
            id: id.into(),
            doc,
            cdc: CdcMeta { op: "update", lsn: Some(5), source_ts_ms: Some(100), kafka_offset: 9 },
        }
    }
    fn delete(id: &str) -> Action {
        Action::Delete { id: id.into() }
    }

    #[test]
    fn dedupe_keeps_the_last_action_per_id() {
        let input = vec![
            (0, index("1", "a")),
            (1, index("2", "b")),
            (2, index("1", "c")),
            (3, delete("2")),
            (4, index("3", "d")),
        ];
        let out = dedupe(input);
        let summary: Vec<_> = out.iter().map(|(i, a)| (*i, a.id().to_string())).collect();
        assert_eq!(summary, [(2, "1".into()), (3, "2".into()), (4, "3".into())]);
        assert_eq!(out[0].1, index("1", "c"));
        assert_eq!(out[1].1, delete("2"));
    }

    #[test]
    fn render_builds_ndjson_with_cdc() {
        let (a, b) = (index("1", "Keyboard"), delete("2"));
        let body = render("products", &[&a, &b], 123);
        let lines: Vec<Value> = body.lines().map(|l| serde_json::from_str(l).unwrap()).collect();
        assert!(body.ends_with('\n'), "_bulk requires a trailing newline");
        assert_eq!(lines.len(), 3);
        assert_eq!(lines[0], json!({ "index": { "_index": "products", "_id": "1" } }));
        assert_eq!(lines[1]["name"], "Keyboard");
        assert_eq!(
            lines[1]["_cdc"],
            json!({ "op": "update", "lsn": 5, "source_ts_ms": 100, "indexed_at_ms": 123, "kafka_offset": 9 })
        );
        assert_eq!(lines[2], json!({ "delete": { "_index": "products", "_id": "2" } }));
    }
}
