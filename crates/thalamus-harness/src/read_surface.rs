//! Bounded, host-authored history for management readers. Cursors verify the entire
//! consumed prefix so edits, branch changes and lost history cannot silently drop rows.
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub const MAX_ENTRIES: usize = 200;
pub const MAX_PAGE_BYTES: usize = 2 * 1024 * 1024;
pub const MAX_ARGUMENT_BYTES: usize = 64 * 1024;
pub const MAX_TEXT_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    Person,
    Assistant,
    Tool,
    Notice,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolStatus {
    Pending,
    Completed,
    Error,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Tool {
    pub name: String,
    pub status: ToolStatus,
    pub arguments_source: String,
    /// JSON source text, not a serialization of a parsed object.
    pub arguments: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub arguments_truncated: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub arguments_full_length: Option<usize>,
}
impl Tool {
    pub fn new(name: String, status: ToolStatus, arguments: &str) -> Self {
        let end = boundary(arguments, MAX_ARGUMENT_BYTES);
        Self {
            name,
            status,
            arguments_source: "host_history".into(),
            arguments: arguments[..end].into(),
            arguments_truncated: end < arguments.len(),
            arguments_full_length: (end < arguments.len()).then_some(arguments.len()),
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Usage {
    pub input: u64,
    pub output: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cache_read: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cache_write: Option<u64>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    pub role: Role,
    pub text: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool: Option<Tool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub usage: Option<Usage>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Page {
    pub entries: Vec<Entry>,
    pub next_cursor: Option<String>,
    pub reset: bool,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum State {
    Open,
    Idle,
    Busy,
    Closed,
    Ended,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LastTurn {
    pub outcome: crate::TurnOutcome,
    pub ended_at_ms: u64,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Todo {
    pub text: String,
    pub status: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Status {
    pub state: State,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ended_reason: Option<crate::ExitReason>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_turn: Option<LastTurn>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub usage_total: Option<Usage>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub todos: Option<Vec<Todo>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result_text: Option<String>,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReadError {
    NotAdmitted,
    SessionGone,
    TransportUnavailable,
    Unsupported,
    InvalidLimit,
    EntryTooLarge,
}

fn boundary(text: &str, max: usize) -> usize {
    let mut end = text.len().min(max);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    end
}

/// Split long text without changing or losing bytes. Usage belongs only to the first
/// segment so consumers cannot count it twice; each tool segment retains its metadata.
pub fn push_text(entries: &mut Vec<(String, Entry)>, id: &str, entry: Entry) {
    let mut offset = 0;
    loop {
        let end = offset + boundary(&entry.text[offset..], MAX_TEXT_BYTES);
        let mut segment = entry.clone();
        segment.text = entry.text[offset..end].into();
        if offset != 0 {
            segment.usage = None;
        }
        entries.push((format!("{id}:{offset}"), segment));
        if end == entry.text.len() {
            break;
        }
        offset = end;
    }
}

/// A versioned cursor covers native session identity, row identities and bytes.
/// It is independent of runner lifetime and deliberately resets after any prefix edit.
pub fn page(
    session: &str,
    rows: &[(String, Entry)],
    cursor: Option<&str>,
    limit: usize,
) -> Result<Page, ReadError> {
    if limit == 0 {
        return Err(ReadError::InvalidLimit);
    }
    let limit = limit.min(MAX_ENTRIES);
    let fingerprint = |end: usize| {
        format!(
            "{:x}",
            Sha256::digest(
                serde_json::to_vec(&(session, &rows[..end])).expect("serializable entries")
            )
        )
    };
    let parsed = cursor.and_then(|c| {
        let mut fields = c.strip_prefix("v1:")?.split(':');
        let end = fields.next()?.parse::<usize>().ok()?;
        let hash = fields.next()?;
        (fields.next().is_none() && end <= rows.len() && fingerprint(end) == hash).then_some(end)
    });
    let reset = cursor.is_some() && parsed.is_none();
    let start = parsed.unwrap_or(0);
    let mut entries = Vec::new();
    let mut bytes = 0;
    for (_, entry) in rows.iter().skip(start).take(limit) {
        let size = serde_json::to_vec(entry).expect("serializable entry").len() + 1;
        if bytes + size > MAX_PAGE_BYTES {
            break;
        }
        entries.push(entry.clone());
        bytes += size;
    }
    if entries.is_empty() && start < rows.len() {
        return Err(ReadError::EntryTooLarge);
    }
    let end = start + entries.len();
    // Keep an anchor even at the tail: the next read must be able to discover new rows.
    let next_cursor = Some(format!("v1:{end}:{}", fingerprint(end)));
    Ok(Page {
        entries,
        next_cursor,
        reset,
    })
}

pub fn total_usage<'a>(entries: impl Iterator<Item = &'a Entry>) -> Option<Usage> {
    let mut total: Option<Usage> = None;
    for usage in entries.filter_map(|entry| entry.usage.as_ref()) {
        let sum = total.get_or_insert(Usage {
            input: 0,
            output: 0,
            cache_read: None,
            cache_write: None,
        });
        sum.input = sum.input.saturating_add(usage.input);
        sum.output = sum.output.saturating_add(usage.output);
        if let Some(value) = usage.cache_read {
            sum.cache_read = Some(sum.cache_read.unwrap_or(0).saturating_add(value));
        }
        if let Some(value) = usage.cache_write {
            sum.cache_write = Some(sum.cache_write.unwrap_or(0).saturating_add(value));
        }
    }
    total
}

/// Internal annotation on decoded host history only. The raw field is captured before
/// decoding objects into `Value`, which would discard key order and number spelling.
pub const RAW_INPUT: &str = "__ck_host_history_input";
pub const RAW_ARGUMENTS: &str = "__ck_host_history_arguments";
pub fn decode_host_history(bytes: &[u8]) -> Result<serde_json::Value, serde_json::Error> {
    use serde_json::{value::RawValue, Value};
    fn decode(raw: &RawValue) -> Result<Value, serde_json::Error> {
        match raw.get().as_bytes().first() {
            Some(b'{') => {
                let fields: std::collections::BTreeMap<String, Box<RawValue>> =
                    serde_json::from_str(raw.get())?;
                let mut result = serde_json::Map::new();
                for (name, value) in fields {
                    let annotation = match name.as_str() {
                        "input" => Some(RAW_INPUT),
                        "arguments" => Some(RAW_ARGUMENTS),
                        _ => None,
                    };
                    if let Some(annotation) = annotation {
                        result.insert(annotation.into(), Value::String(value.get().into()));
                    }
                    if name != RAW_INPUT && name != RAW_ARGUMENTS {
                        result.insert(name, decode(&value)?);
                    }
                }
                Ok(Value::Object(result))
            }
            Some(b'[') => {
                let values: Vec<Box<RawValue>> = serde_json::from_str(raw.get())?;
                values
                    .iter()
                    .map(|raw| decode(raw))
                    .collect::<Result<Vec<_>, _>>()
                    .map(Value::Array)
            }
            _ => serde_json::from_str(raw.get()),
        }
    }
    // Validate once with serde's recursion limit before recursively walking raw spans.
    let _: Value = serde_json::from_slice(bytes)?;
    let raw: Box<RawValue> = serde_json::from_slice(bytes)?;
    decode(&raw)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn row() -> (String, Entry) {
        (
            "a".into(),
            Entry {
                role: Role::Assistant,
                text: "hello".into(),
                tool: None,
                usage: None,
            },
        )
    }
    #[test]
    fn unhonourable_cursor_resets_instead_of_skipping() {
        let rows = vec![row()];
        let first = page("native", &rows, None, 1).unwrap();
        let mut changed = rows.clone();
        changed[0].1.text = "changed".into();
        let read = page("native", &changed, first.next_cursor.as_deref(), 1).unwrap();
        assert!(read.reset);
        assert_eq!(read.entries, vec![changed[0].1.clone()]);
        assert!(
            page("other", &rows, first.next_cursor.as_deref(), 1)
                .unwrap()
                .reset
        );
        assert!(page("native", &rows, Some("bad"), 1).unwrap().reset);
        assert!(
            !page("native", &rows, first.next_cursor.as_deref(), 1)
                .unwrap()
                .reset
        );
    }
    #[test]
    fn missing_usage_is_absent_not_zero() {
        assert_eq!(total_usage([&row().1].into_iter()), None);
        let mut row = row();
        row.1.usage = Some(Usage {
            input: 0,
            output: 0,
            cache_read: None,
            cache_write: None,
        });
        assert_eq!(total_usage([&row.1].into_iter()).unwrap().input, 0);
    }
    #[test]
    fn arguments_preserve_json_source_and_bound_bytes() {
        let raw = "{ \"z\": 1, \"a\": [2] }";
        let host = decode_host_history(format!("{{\"arguments\":{raw}}}").as_bytes()).unwrap();
        assert_eq!(
            Tool::new(
                "tool".into(),
                ToolStatus::Completed,
                host[RAW_ARGUMENTS].as_str().unwrap()
            )
            .arguments,
            raw
        );
        let raw = "é".repeat(MAX_ARGUMENT_BYTES);
        let tool = Tool::new("tool".into(), ToolStatus::Pending, &raw);
        assert!(tool.arguments_truncated);
        assert_eq!(tool.arguments_full_length, Some(raw.len()));
        assert_eq!(tool.arguments.len(), MAX_ARGUMENT_BYTES);
    }
    #[test]
    fn pages_bound_serialized_bytes_and_reassemble_text() {
        let text = "\u{0001}".repeat(MAX_TEXT_BYTES * 20);
        let mut rows = vec![];
        push_text(
            &mut rows,
            "long",
            Entry {
                role: Role::Person,
                text: text.clone(),
                tool: None,
                usage: None,
            },
        );
        let mut cursor = None;
        let mut result = String::new();
        loop {
            let p = page("native", &rows, cursor.as_deref(), usize::MAX).unwrap();
            assert!(serde_json::to_vec(&p).unwrap().len() < 4 * 1024 * 1024);
            if p.entries.is_empty() {
                break;
            }
            for e in p.entries {
                result.push_str(&e.text);
            }
            cursor = p.next_cursor;
        }
        assert_eq!(result, text);
    }
}
