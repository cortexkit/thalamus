//! Reunite the kit's native message body with its read envelope before looking up
//! cut counts in the test runner's SQLite store. The kit checks display rows separately.
use super::host::Host;
use cortexkit_role_llm_runner_conformance::ToolResultCutObservation;
use rusqlite::{params, Connection, OpenFlags};
use serde_json::Value;
use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
};

/// Cargo builds the probe and the harness executable from the same source tree.
/// Refuse to guess if the runner's activation declaration changes shape.
pub(super) fn enabled() -> bool {
    let source = include_str!(
        "../../../../crates/thalamus-harness-runner/src/native_tools/result_intake.rs"
    );
    let mut constants = source
        .lines()
        .filter_map(|line| line.strip_prefix("pub(crate) const CUT_TOOL_RESULTS: bool = "));
    let value = match constants.next() {
        Some("true;") => true,
        Some("false;") => false,
        other => panic!("expected a literal CUT_TOOL_RESULTS declaration, got {other:?}"),
    };
    assert!(
        constants.next().is_none(),
        "duplicate CUT_TOOL_RESULTS declaration"
    );
    value
}

#[derive(Clone, PartialEq, Eq)]
struct Location {
    store: PathBuf,
    session_ref: String,
    mid: String,
}

#[derive(Default)]
pub(super) struct Reads {
    case: String,
    entries: Vec<(Value, Location)>,
}

impl Reads {
    pub(super) fn begin(&mut self, case: &str) {
        if self.case != case {
            self.case = case.to_owned();
            self.entries.clear();
        }
    }

    pub(super) fn observe(
        &self,
        host: Host,
        message: &Value,
        call: &str,
    ) -> Option<ToolResultCutObservation> {
        let locations = self
            .entries
            .iter()
            .filter_map(|(body, at)| (body == message).then_some(at));
        let at = unique(locations)?;
        let result = host.native_cut_result(message, &at.mid, call)?;
        match read_counts(at, &result.join) {
            Ok(counts) => counts.map(|(lines, bytes)| result.observation(lines, bytes)),
            Err(error) => {
                eprintln!("KIT_CUT_STORE_ERROR mid={}: {error}", at.mid);
                None
            }
        }
    }
}

/// The hook receives only the body. Keep its original envelope's opaque message id,
/// especially for Claude Code where the native body has no id at all.
pub(super) struct Capture {
    reads: Arc<Mutex<Reads>>,
    host: Host,
    store: PathBuf,
    session_ref: String,
}

impl Capture {
    pub(super) fn new(
        reads: Arc<Mutex<Reads>>,
        host: Host,
        root: PathBuf,
        session_ref: String,
    ) -> Self {
        Self {
            reads,
            host,
            store: root.join("data/cortexkit/thalamus-harness/store.db"),
            session_ref,
        }
    }

    pub(super) fn read_page(&self, page: &Value) {
        let Some(messages) = page["messages"].as_array() else {
            return;
        };
        let mut reads = self.reads.lock().unwrap();
        for entry in messages {
            let Some(mid) = entry["mid"].as_str().filter(|mid| !mid.is_empty()) else {
                continue;
            };
            let body = &entry["message"];
            if !self.host.may_hold_result(body) {
                continue;
            }
            let at = Location {
                store: self.store.clone(),
                session_ref: self.session_ref.clone(),
                mid: mid.to_owned(),
            };
            if !reads
                .entries
                .iter()
                .any(|(known, location)| known == body && *location == at)
            {
                reads.entries.push((body.clone(), at));
            }
        }
    }
}

enum Join {
    Embedded(String),
    Separate(String),
}

fn read_counts(at: &Location, join: &Join) -> rusqlite::Result<Option<(u64, u64)>> {
    let conn = Connection::open_with_flags(&at.store, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let (clause, key) = match join {
        Join::Embedded(key) => ("call_key=?2", key),
        // The host proved this association at intake. Do not recover it from a
        // nearby assistant row or a tool_call_id (which a model can reuse).
        Join::Separate(part) => ("result_part=?2 AND result_mid=?3", part),
    };
    let mut stmt = conn.prepare(&format!(
        "SELECT lines_omitted, bytes_omitted FROM harness_runner_tool_result
         WHERE session_ref=?1 AND {clause} AND lines_omitted IS NOT NULL LIMIT 2"
    ))?;
    let mut rows = match join {
        Join::Embedded(_) => stmt.query(params![at.session_ref, key])?,
        Join::Separate(_) => stmt.query(params![at.session_ref, key, at.mid])?,
    };
    let Some(row) = rows.next()? else {
        return Ok(None);
    };
    let count = |column| {
        let value: i64 = row.get(column)?;
        u64::try_from(value).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(column, value))
    };
    let counts = (count(0)?, count(1)?);
    Ok(rows.next()?.is_none().then_some(counts))
}

struct NativeResult {
    join: Join,
    text: String,
    error: bool,
}

impl NativeResult {
    fn observation(self, lines: u64, bytes: u64) -> ToolResultCutObservation {
        if self.error {
            // The native hosts can store a refusal as the runner's typed outcome
            // serialized in an error block. Read its message/code, not the note.
            if let Ok(outcome) = serde_json::from_str::<Value>(&self.text) {
                if outcome["outcome"] == "provider_error" {
                    if let (Some(text), Some(code)) =
                        (outcome["message"].as_str(), outcome["code"].as_str())
                    {
                        return ToolResultCutObservation::new(
                            text,
                            true,
                            Some(code.to_owned()),
                            lines,
                            bytes,
                        );
                    }
                }
            }
        }
        ToolResultCutObservation::new(self.text, self.error, None, lines, bytes)
    }
}

fn unique<T>(mut values: impl Iterator<Item = T>) -> Option<T> {
    let first = values.next()?;
    values.next().is_none().then_some(first)
}

fn text_content(content: &Value) -> Option<String> {
    if let Some(text) = content.as_str() {
        return Some(text.to_owned());
    }
    content
        .as_array()?
        .iter()
        .filter(|block| block["type"] == "text")
        .map(|block| block["text"].as_str())
        .collect()
}

impl Host {
    fn may_hold_result(self, body: &Value) -> bool {
        match self {
            Self::OpenCode2 => body["type"] == "assistant",
            Self::Pi => body["type"] == "message" && body["message"]["role"] == "toolResult",
            Self::ClaudeCode => body["role"] == "user",
        }
    }

    fn native_cut_result(self, body: &Value, mid: &str, call: &str) -> Option<NativeResult> {
        if call.is_empty() || !self.may_hold_result(body) {
            return None;
        }
        match self {
            Self::OpenCode2 if body["id"] == mid => {
                let part = unique(
                    body["content"]
                        .as_array()?
                        .iter()
                        .filter(|part| part["type"] == "tool" && part["id"] == call),
                )?;
                let state = &part["state"];
                let (text, error) = match state["status"].as_str()? {
                    "completed" => (text_content(&state["content"])?, false),
                    "error" => (state["error"]["message"].as_str()?.to_owned(), true),
                    _ => return None,
                };
                Some(NativeResult {
                    join: Join::Embedded(format!("{mid}/{call}")),
                    text,
                    error,
                })
            }
            Self::Pi if body["id"] == mid && body["message"]["toolCallId"] == call => {
                let result = &body["message"];
                Some(NativeResult {
                    join: Join::Separate("0".into()),
                    text: text_content(&result["content"])?,
                    error: result["isError"].as_bool()?,
                })
            }
            Self::ClaudeCode => {
                let (index, result) = unique(
                    body["content"]
                        .as_array()?
                        .iter()
                        .enumerate()
                        .filter(|(_, block)| {
                            block["type"] == "tool_result" && block["tool_use_id"] == call
                        }),
                )?;
                Some(NativeResult {
                    join: Join::Separate(index.to_string()),
                    text: text_content(&result["content"])?,
                    error: result["is_error"] == true,
                })
            }
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn cut_observation_requires_the_exact_stored_join_on_each_host() {
        let temp = tempfile::tempdir().unwrap();
        let reads = Arc::new(Mutex::new(Reads::default()));
        let note_like = "[The runner cut this result: 5 more lines (123 bytes) were left out.]";
        let cases = [
            (
                Host::OpenCode2,
                "oc-mid",
                note_like,
                json!({
                    "id":"oc-mid", "type":"assistant", "content":[{"type":"tool","id":"reused",
                    "state":{"status":"completed","content":[{"type":"text","text":note_like}]}}]
                }),
            ),
            (
                Host::Pi,
                "pi-mid",
                note_like,
                json!({"type":"message","id":"pi-mid",
                    "message":{"role":"toolResult","toolCallId":"reused","isError":false,
                    "content":[{"type":"text","text":note_like}]}
                }),
            ),
            (
                Host::ClaudeCode,
                "cc-mid",
                note_like,
                json!({"role":"user","content":[
                    {"type":"text","text":"unrelated"}, {"type":"tool_result","tool_use_id":"reused",
                    "is_error":true,"content":json!({"outcome":"provider_error","code":"own_code",
                    "message":note_like}).to_string()}
                ]}),
            ),
        ];
        for (host, mid, text, body) in cases {
            let capture = Capture::new(
                reads.clone(),
                host,
                temp.path().to_owned(),
                "session".into(),
            );
            reads.lock().unwrap().begin(host.harness());
            let page = json!({"messages":[{"mid":mid,"message":body} ]});
            capture.read_page(&page);
            capture.read_page(&page); // A later poll can repeat the same page.
            std::fs::create_dir_all(capture.store.parent().unwrap()).unwrap();
            let db = Connection::open(&capture.store).unwrap();
            db.execute_batch(
                "DROP TABLE IF EXISTS harness_runner_tool_result;
                CREATE TABLE harness_runner_tool_result(session_ref TEXT,call_key TEXT,
                    result_mid TEXT,result_part TEXT,lines_omitted INTEGER,bytes_omitted INTEGER);
                INSERT INTO harness_runner_tool_result VALUES
                    ('other-session','oc-mid/reused','pi-mid','0',8,8),
                    ('other-session','another/reused','cc-mid','1',8,8),
                    ('session','other-oc-mid/reused','other-mid','0',9,9),
                    ('session','unrelated','pi-mid','1',9,9),
                    ('session','unrelated','cc-mid','0',9,9);",
            )
            .unwrap();
            let read = |call| reads.lock().unwrap().observe(host, &body, call);
            assert!(read("reused").is_none());
            let (key, result_mid, part) = match host {
                Host::OpenCode2 => ("oc-mid/reused", None, None),
                Host::Pi => ("journal/assistant/reused", Some(mid), Some("0")),
                Host::ClaudeCode => ("assistant/reused", Some(mid), Some("1")),
            };
            db.execute(
                "INSERT INTO harness_runner_tool_result VALUES('session',?1,?2,?3,0,1)",
                params![key, result_mid, part],
            )
            .unwrap();
            assert!(read("other-call").is_none());
            assert_eq!(
                read("reused"),
                Some(ToolResultCutObservation::new(
                    text,
                    host == Host::ClaudeCode,
                    (host == Host::ClaudeCode).then(|| "own_code".into()),
                    0,
                    1,
                ))
            );
            if host == Host::ClaudeCode {
                capture.read_page(&json!({"messages":[{"mid":"ambiguous","message":body}]}));
                assert!(read("reused").is_none());
            } else if host == Host::Pi {
                db.execute(
                    "INSERT INTO harness_runner_tool_result
                    VALUES('session','another-assistant/reused','pi-mid','0',2,3)",
                    [],
                )
                .unwrap();
                assert!(read("reused").is_none());
            }
        }
    }
}
