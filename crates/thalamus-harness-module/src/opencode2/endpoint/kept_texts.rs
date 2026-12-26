//! The texts of the rows below a compaction marker, as OpenCode wrote them.
use serde_json::Value;

/// The JSON text OpenCode wrote for each row one session keeps below compaction marker
/// `marker`, by message id.
#[derive(Default)]
pub(super) struct KeptTexts {
    pub(super) marker: String,
    pub(super) texts: std::collections::HashMap<String, String>,
}

impl KeptTexts {
    /// For each of `rows`, its kept text while that text still decodes to the row, and
    /// `None` for a row to read afresh: one not kept yet, or one OpenCode rewrote since
    /// its text was kept. Every text is taken out; the caller keeps the current ones again.
    pub(super) fn reuse(&mut self, rows: &[Value]) -> Vec<Option<String>> {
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
fn decodes_to(text: &str, row: &Value) -> bool {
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
    };
    assert_eq!(
        kept.reuse(std::slice::from_ref(&waiting)),
        [Some(text.clone())]
    );

    // Any other change is a rewrite, and the row is read again.
    let mut rewritten = waiting;
    rewritten["finish"] = serde_json::json!("stop");
    kept.texts.insert("msg_1".into(), text);
    assert_eq!(kept.reuse(&[rewritten]), [None]);
}
