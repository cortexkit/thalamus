//! The texts of the rows below a compaction marker, as OpenCode wrote them.
use crate::runner::store::harness_content::Row;
use serde_json::{json, Value};
use std::sync::{Arc, Weak};

/// The most row text one page of a rows answer carries, unless its first row alone is
/// larger. A plugin answer travels to the holder as one line, base64 over JSON-escaped
/// texts, so at most about 2.7 times this; the holder closes the module's connection on a
/// line over 16 MiB (`thalamus_holder::protocol::MAX_LINE`).
pub(super) const ROWS_PAGE_BYTES: usize = crate::runner::person_store::KEPT_PAGE_BYTES;

/// One page of the rows kept below a compaction marker, as `page` asks for it:
/// `{from, set?}`. The answer holds the texts from row `from` on, up to
/// [`ROWS_PAGE_BYTES`], with `next`, the row the following page starts at, while rows
/// remain. `set` names the rows answered (their ids, digested), and a later page that
/// names a different set is refused `rows_changed`: the view moved between pages, and the
/// plugin reads the rows again from the first.
pub(crate) fn rows_page(rows: &[Row], texts: &[impl AsRef<str>], page: &Value) -> Value {
    use sha2::{Digest, Sha256};
    let mut digest = Sha256::new();
    for row in rows {
        digest.update(row["id"].as_str().unwrap_or_default().as_bytes());
        digest.update(b"\n");
    }
    let set: String = digest
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    let from = page["from"].as_u64().unwrap_or(0) as usize;
    let named = page["set"].as_str();
    if from > texts.len()
        || named.is_some_and(|named| named != set)
        || (from > 0 && named.is_none())
    {
        return json!({"refused": "rows_changed"});
    }
    let mut end = from;
    let mut bytes = 0;
    while end < texts.len() && (end == from || bytes + texts[end].as_ref().len() <= ROWS_PAGE_BYTES)
    {
        bytes += texts[end].as_ref().len();
        end += 1;
    }
    let more = end < texts.len();
    let mut answer = json!({"set": set});
    answer["row_texts"] = Value::Array(
        texts[from..end]
            .iter()
            .map(|text| Value::String(text.as_ref().to_owned()))
            .collect(),
    );
    if more {
        answer["next"] = json!(end);
    }
    answer
}

/// The JSON text OpenCode wrote for each row one session keeps below compaction marker
/// `marker`, by message id.
#[derive(Default)]
pub(super) struct KeptTexts {
    pub(super) marker: String,
    pub(super) texts: std::collections::HashMap<String, String>,
    // The host replaces the Arc even when an edit keeps the message ID.
    // Weak references let the host evict a large window between pages.
    checked: Vec<Weak<Value>>,
}

impl KeptTexts {
    pub(super) fn remember(&mut self, rows: &[Row], matched: bool) {
        self.checked.clear();
        if matched && self.texts.len() == rows.len() {
            self.checked.extend(rows.iter().map(Arc::downgrade));
        }
    }

    pub(super) fn continuation(&self, marker: &str, rows: &[Row], page: &Value) -> Option<Value> {
        if self.marker != marker || self.checked.is_empty() || self.checked.len() != rows.len() {
            return None;
        }
        let texts = self
            .checked
            .iter()
            .zip(rows)
            .map(|(checked, current)| {
                if checked.as_ptr() != Arc::as_ptr(current) {
                    return None;
                }
                self.texts.get(current["id"].as_str()?)
            })
            .collect::<Option<Vec<_>>>()?;
        Some(rows_page(rows, &texts, page))
    }

    /// For each of `rows`, its kept text while that text still decodes to the row, and
    /// `None` for a row to read afresh: one not kept yet, or one OpenCode rewrote since
    /// its text was kept. Every text is taken out; the caller keeps the current ones again.
    pub(super) fn reuse(&mut self, rows: &[Row]) -> Vec<Option<String>> {
        let mut texts = std::mem::take(&mut self.texts);
        rows.iter()
            .map(|row| {
                let text = texts.remove(row["id"].as_str()?)?;
                decodes_to(&text, row).then_some(text)
            })
            .collect()
    }
}

/// Whether JSON `text` decodes to `row`.
pub(super) fn decodes_to(text: &str, row: &Value) -> bool {
    serde_json::from_str::<Value>(text).is_ok_and(|decoded| same_message(&decoded, row))
}

/// Whether two copies of a row are the same message. OpenCode takes a failed reply's note
/// about its next try (`retry`) away once that try runs. No request is built from it.
pub(super) fn same_message(one: &Value, other: &Value) -> bool {
    use crate::runner::store::harness_content::omit_opencode2_retry;
    if one.get("retry") == other.get("retry") {
        return one == other;
    }
    let (mut one, mut other) = (one.clone(), other.clone());
    omit_opencode2_retry(&mut one);
    omit_opencode2_retry(&mut other);
    one == other
}

#[test]
fn a_kept_text_outlives_the_retry_note_of_its_reply() {
    let waiting = serde_json::json!({"id": "msg_1", "type": "assistant", "content": [],
        "finish": "error", "retry": {"attempt": 2, "at": 7}});
    let mut tried = waiting.clone();
    tried.as_object_mut().unwrap().remove("retry");
    let text = tried.to_string();
    let mut kept = KeptTexts {
        marker: "msg_0".into(),
        texts: [("msg_1".to_owned(), text.clone())].into(),
        ..Default::default()
    };
    let waiting = Arc::new(waiting);
    assert_eq!(
        kept.reuse(std::slice::from_ref(&waiting)),
        [Some(text.clone())]
    );

    // Any other change is a rewrite, and the row is read again.
    let mut rewritten = (*waiting).clone();
    rewritten["finish"] = serde_json::json!("stop");
    kept.texts.insert("msg_1".into(), text);
    assert_eq!(kept.reuse(&[Arc::new(rewritten)]), [None]);
}

#[test]
fn a_continuation_reuses_only_the_exact_window_and_preserves_wire_order() {
    let texts = [r#"{"id":"a","x":1}"#, r#"{"x":2,"id":"b"}"#];
    let rows = texts.map(|text| Row::new(serde_json::from_str(text).unwrap()));
    let mut kept = KeptTexts {
        marker: "marker".into(),
        texts: [("a".into(), texts[0].into()), ("b".into(), texts[1].into())].into(),
        ..Default::default()
    };
    kept.remember(&rows, true);
    let set = rows_page(&rows, &texts, &json!({"from":0}))["set"].clone();
    let page = json!({"from":1,"set":set});
    assert_eq!(
        kept.continuation("marker", &rows, &page).unwrap()["row_texts"],
        json!([texts[1]])
    );
    assert_eq!(
        kept.continuation("marker", &rows, &json!({"from":1,"set":"old"}))
            .unwrap()["refused"],
        "rows_changed"
    );
    assert!(kept.continuation("other", &rows, &page).is_none());
    assert!(kept.continuation("marker", &rows[1..], &page).is_none());
    let mut changed = rows.clone();
    changed.swap(0, 1);
    assert!(kept.continuation("marker", &changed, &page).is_none());
    changed = rows.clone();
    Arc::make_mut(&mut changed[0])["x"] = json!(3);
    assert!(kept.continuation("marker", &changed, &page).is_none());
    kept.remember(&rows, false);
    assert!(kept.continuation("marker", &rows, &page).is_none());
    kept.remember(&rows, true);
    let weak = Arc::downgrade(&rows[0]);
    drop(rows);
    assert!(weak.upgrade().is_none());
}
