//! Reunite the kit's native message body with its read envelope before looking up
//! cut counts in the test runner's SQLite store. The kit checks display rows separately.
use super::host::Host;
use cortexkit_role_llm_runner::tool_result_limit::{HostErrorLimit, CLAUDE_CODE_TEXT_ERROR_LIMIT};
use cortexkit_role_llm_runner_conformance::ToolResultCutObservation;
use harness_llm_runner_conformance::SCRIPTED_TOOL_ERROR;
use rusqlite::{params, Connection, OpenFlags};
use serde_json::{json, Value};
use std::{
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

/// The probe and the harness executable link the same runner crate.
pub(super) fn enabled() -> bool {
    thalamus_harness_module::native_tools::EXPECT_RESULT_CUT
}

pub(super) fn host_error_limit(host: Host) -> Option<HostErrorLimit> {
    (enabled() && host == Host::ClaudeCode).then_some(CLAUDE_CODE_TEXT_ERROR_LIMIT)
}

pub(super) fn render_claude_refusal(message: &str) -> String {
    json!({"outcome":"provider_error","code":SCRIPTED_TOOL_ERROR,"message":message,"detail":null})
        .to_string()
}

/// A read of the format the runner committed before sending a provider call.
pub(super) struct DispatchFormatProbe {
    store: PathBuf,
    session_ref: String,
    pub(super) observed: Vec<Result<String, String>>,
}

impl DispatchFormatProbe {
    pub(super) fn new(root: &Path, session_ref: String) -> Self {
        Self {
            store: root.join("data/cortexkit/thalamus-harness/store.db"),
            session_ref,
            observed: Vec::new(),
        }
    }

    pub(super) fn observe(&mut self, request: &Value) {
        let result = self.read(request).map_err(|error| error.to_string());
        self.observed.push(result);
    }

    fn read(&self, request: &Value) -> rusqlite::Result<String> {
        let call = &request["native_call"];
        let conn = Connection::open_with_flags(&self.store, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        // The provider has not replied yet. Match the format to the dispatched
        // attempt, not a row left over from an earlier dispatch of the same call.
        conn.query_row(
            "SELECT f.result_format FROM harness_runner_tool_result f
             JOIN harness_runner_tool_call c USING (session_ref, call_key)
             WHERE f.session_ref=?1 AND f.call_key=?2 AND c.tool_call_id=?3
               AND c.provider=?4 AND c.schema_pin=?5 AND c.state='dispatched'
               AND (f.incarnation,f.dispatches,f.provider_key)
                 = (c.incarnation,c.dispatches,c.provider_key)",
            params![
                self.session_ref,
                call["call_key"].as_str(),
                call["tool_call_id"].as_str(),
                request["provider"].as_str(),
                call["schema_pin"].as_str(),
            ],
            |row| row.get(0),
        )
    }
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
    note_part: Option<String>,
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
        let observation = ToolResultCutObservation::new(self.text, self.error, None, lines, bytes);
        match self.note_part {
            Some(note) => observation.with_note_part(note),
            None => observation,
        }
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
                    note_part: None,
                })
            }
            Self::Pi if body["id"] == mid && body["message"]["toolCallId"] == call => {
                let result = &body["message"];
                Some(NativeResult {
                    join: Join::Separate("0".into()),
                    text: text_content(&result["content"])?,
                    error: result["isError"].as_bool()?,
                    note_part: None,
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
                let content = &result["content"];
                // Report the note as its own part only when the transcript retained
                // the part boundary; a joined string cannot show how the note began.
                let note_part = content.as_array().and_then(|parts| {
                    let mut texts = parts.iter().filter(|part| part["type"] == "text");
                    texts.next()?;
                    texts.next_back()?.get("text")?.as_str().map(str::to_owned)
                });
                Some(NativeResult {
                    join: Join::Separate(index.to_string()),
                    text: text_content(content)?,
                    error: result["is_error"] == true,
                    note_part,
                })
            }
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn claude_host_error_limit_uses_the_compiled_cut_and_production_refusal_rendering() {
        use thalamus_harness_module::native_tools::{claude_code_failed_results, Outcome};

        assert_eq!(host_error_limit(Host::ClaudeCode).is_some(), enabled());
        assert!(host_error_limit(Host::OpenCode2).is_none());
        assert!(host_error_limit(Host::Pi).is_none());
        let message = "quote\" slash\\ control\u{1} 😀\n";
        let rendered = render_claude_refusal(message);
        assert_eq!(
            rendered,
            (claude_code_failed_results().refusal_text)(&Outcome::ProviderError {
                code: "scripted_tool_error".into(),
                message: message.into(),
                detail: Value::Null,
            })
        );
    }

    #[test]
    fn claude_cut_observes_failed_text_and_only_a_separately_stored_note_part() {
        let call = "failed-call";
        let note = "\n[The runner cut this result: 5 more lines (123 bytes) were left out.]";
        let text = format!("kept 😀{note}");
        for (content, stored_note) in [
            (
                json!([{"type":"text","text":"kept 😀"},{"type":"text","text":note}]),
                Some(note.to_owned()),
            ),
            (json!(&text), None),
        ] {
            let body = json!({"role":"user","content":[{
                "type":"tool_result","tool_use_id":call,"is_error":true,"content":content
            }]});
            let observed = Host::ClaudeCode
                .native_cut_result(&body, "result-mid", call)
                .unwrap()
                .observation(0, 7);
            assert_eq!(observed.text, text);
            assert!(observed.is_error);
            assert_eq!(observed.error_code, None);
            assert_eq!(observed.note_part, stored_note);
            assert_eq!((observed.lines_omitted, observed.bytes_omitted), (0, 7));
        }
    }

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
