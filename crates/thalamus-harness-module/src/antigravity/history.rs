//! Point reads and bounded step pages from the agent's read-only SQLite journal.

use super::descriptor::{self, Decoder, Message};
use crate::runner::store::harness_content::HarnessContent;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use rusqlite::{Connection, OpenFlags, OptionalExtension};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub(super) const PAGE: usize = 32;
const MAX_STEP: i64 = 16 * 1024 * 1024;
const CONVERSATIONS: &str = ".gemini/antigravity-cli/conversations";

mod kept;

pub(super) fn path(home: &Path, id: uuid::Uuid) -> PathBuf {
    home.join(CONVERSATIONS).join(format!("{id}.db"))
}

pub(super) fn mid(idx: i64) -> String {
    format!("step-{idx}")
}

pub(super) fn index(mid: &str) -> Option<i64> {
    let tail = mid.strip_prefix("step-")?;
    let index = tail.parse::<i64>().ok()?;
    (index >= 0 && index.to_string() == tail).then_some(index)
}

pub(super) struct Journal {
    file: PathBuf,
    /// The saved copy of steps the agent may since have emptied.
    kept: PathBuf,
    decoder: Arc<Decoder>,
}

impl Journal {
    pub fn new(file: PathBuf, decoder: Arc<Decoder>) -> Self {
        Self {
            kept: kept::file(&file),
            file,
            decoder,
        }
    }

    fn open(&self) -> Result<Option<Connection>, String> {
        open_steps(&self.file)
    }

    /// The body of one stored step, from its saved payload if the agent emptied it. A step
    /// emptied before it was saved stays the placeholder, which no reader takes for the
    /// original: its digest differs from the one recorded when the step was stored.
    fn row(&self, saved: &kept::Saved<'_>, idx: i64, payload: &[u8]) -> Result<Value, String> {
        let stored = body(idx, payload, &self.decoder)?;
        if stored["status"] != STEP_CLEARED {
            return Ok(stored);
        }
        match saved.payload(idx)? {
            Some(original) => body(idx, &original, &self.decoder),
            None => Ok(stored),
        }
    }

    /// The move renames the conversation, but the agent continues to send its
    /// original root ID. Read that distinct ID only from the same top-level journal.
    pub(super) fn moved_root(&self, native: uuid::Uuid) -> Option<uuid::Uuid> {
        let db = self.open().ok()??;
        let bytes: Vec<u8> = db
            .query_row(
                "SELECT data FROM trajectory_metadata_blob WHERE id='main' AND length(data)<=?1
             AND (SELECT count(*) FROM trajectory_meta)=1
             AND EXISTS (SELECT 1 FROM trajectory_meta WHERE cascade_id=?2)
             AND NOT EXISTS (SELECT 1 FROM parent_references)",
                rusqlite::params![MAX_STEP, native.to_string()],
                |row| row.get(0),
            )
            .ok()?;
        self.decoder.conversation_root(&bytes)
    }

    fn select(
        &self,
        predicate: &str,
        args: impl rusqlite::Params,
    ) -> Result<Vec<(i64, Value)>, String> {
        let Some(connection) = self.open()? else {
            return Ok(Vec::new());
        };
        let query = format!("SELECT idx, CASE WHEN length(step_payload) <= {MAX_STEP} THEN step_payload END FROM steps {predicate}");
        let mut query = connection
            .prepare(&query)
            .map_err(|error| error.to_string())?;
        let mut cursor = query.query(args).map_err(|error| error.to_string())?;
        let saved = kept::Saved::new(&self.kept);
        let mut found = Vec::new();
        while let Some(row) = cursor.next().map_err(|error| error.to_string())? {
            let idx: i64 = row.get(0).map_err(|error| error.to_string())?;
            let payload = row
                .get_ref(1)
                .ok()
                .and_then(|value| value.as_blob().ok())
                .ok_or_else(|| format!("Antigravity step {idx} payload is missing or oversized"))?;
            found.push((idx, self.row(&saved, idx, payload)?));
        }
        Ok(found)
    }

    pub fn point(&self, idx: i64) -> Result<Option<Value>, String> {
        Ok(self
            .select("WHERE idx = ?1", [idx])?
            .pop()
            .map(|(_, body)| body))
    }

    /// The provider's id of the response step `idx` stores, read apart from its body: the
    /// body's digest is the step's identity in the index, so it can't gain a member.
    pub(super) fn response_id(&self, idx: i64) -> Result<Option<String>, String> {
        let Some(connection) = self.open()? else {
            return Ok(None);
        };
        let payload: Option<Vec<u8>> = connection
            .query_row(
                "SELECT step_payload FROM steps WHERE idx=?1 AND length(step_payload)<=?2",
                [idx, MAX_STEP],
                |row| row.get(0),
            )
            .optional()
            .map_err(|error| error.to_string())?;
        let Some(payload) = payload else {
            return Ok(None);
        };
        let step = self.decoder.step(&payload)?;
        let id = step
            .named("metadata")
            .and_then(|metadata| metadata.named("model_usage"))
            .and_then(|usage| usage.text("response_id"))
            .map(str::to_owned);
        Ok(id.filter(|id| !id.is_empty()))
    }

    pub fn page(&self, after: i64) -> Result<Vec<(i64, Value)>, String> {
        self.select("WHERE idx > ?1 ORDER BY idx LIMIT ?2", [after, PAGE as i64])
    }

    pub fn newest(&self, count: usize) -> Result<Vec<(i64, Value)>, String> {
        let mut rows = self.select("ORDER BY idx DESC LIMIT ?1", [count.min(PAGE) as i64])?;
        rows.reverse();
        Ok(rows)
    }

    pub fn before(&self, before: i64, floor: i64) -> Result<Vec<(i64, Value)>, String> {
        self.select(
            "WHERE idx < ?1 AND idx > ?2 ORDER BY idx DESC LIMIT ?3",
            [before, floor, PAGE as i64],
        )
    }
}

/// A step database for reading. `None` when it doesn't exist or has no steps table yet: a
/// newly opened ACP session can have a database before its first step.
fn open_steps(file: &Path) -> Result<Option<Connection>, String> {
    if !file.try_exists().map_err(|error| error.to_string())? {
        return Ok(None);
    }
    let connection = Connection::open_with_flags(
        file,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(|error| error.to_string())?;
    connection
        .busy_timeout(std::time::Duration::from_secs(2))
        .map_err(|error| error.to_string())?;
    let steps = connection
        .query_row(
            "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='steps'",
            [],
            |_| Ok(()),
        )
        .optional()
        .map_err(|error| error.to_string())?;
    Ok(steps.map(|()| connection))
}

pub(crate) fn reader(
    file: &Path,
    executable: &Path,
    version: &str,
    sha256: &str,
) -> Result<Arc<dyn HarnessContent>, String> {
    let (_, decoder) = descriptor::load(executable, version, Some(sha256))?;
    Ok(Arc::new(Journal::new(file.to_path_buf(), decoder)))
}

impl HarnessContent for Journal {
    fn messages(&self, mids: &[&str]) -> Result<HashMap<String, Value>, String> {
        let mut found = HashMap::with_capacity(mids.len());
        let Some(connection) = self.open()? else {
            return Ok(found);
        };
        // Keep all requested points in one SQLite read snapshot. No scan fills in gaps.
        let tx = connection
            .unchecked_transaction()
            .map_err(|error| error.to_string())?;
        let mut query = tx.prepare(&format!("SELECT CASE WHEN length(step_payload) <= {MAX_STEP} THEN step_payload END FROM steps WHERE idx = ?1"))
            .map_err(|error| error.to_string())?;
        let saved = kept::Saved::new(&self.kept);
        for &id in mids {
            let Some(idx) = index(id) else { continue };
            let mut rows = query.query([idx]).map_err(|error| error.to_string())?;
            if let Some(row) = rows.next().map_err(|error| error.to_string())? {
                let payload = row
                    .get_ref(0)
                    .ok()
                    .and_then(|value| value.as_blob().ok())
                    .ok_or_else(|| {
                        format!("Antigravity step {idx} payload is missing or oversized")
                    })?;
                found.insert(id.to_owned(), self.row(&saved, idx, payload)?);
            }
        }
        Ok(found)
    }

    fn profile(&self) -> &'static str {
        crate::compaction::GEMINI_SERIALIZER_PROFILE
    }

    /// The stored steps after `after` (all of them when `None`), read a page at a time.
    /// The journal is one line of steps the agent only appends to, rewriting at most its
    /// newest on a resume, so `None` only when `after` is no longer stored.
    fn transcript_after(
        &self,
        after: Option<&str>,
    ) -> Result<Option<Vec<crate::runner::store::harness_content::Row>>, String> {
        let mut from = match after {
            None => -1,
            Some(mid) => match index(mid) {
                Some(idx) if self.point(idx)?.is_some() => idx,
                _ => return Ok(None),
            },
        };
        let mut rows = Vec::new();
        loop {
            let page = self.page(from)?;
            let full = page.len() >= PAGE;
            if let Some((idx, _)) = page.last() {
                from = *idx;
            }
            rows.extend(page.into_iter().map(|(_, body)| Arc::new(body)));
            if !full {
                return Ok(Some(rows));
            }
        }
    }
}

fn timestamp(time: Option<Message<'_>>) -> Option<u64> {
    let time = time?;
    let seconds = time.number("seconds")?;
    seconds
        .checked_mul(1000)?
        .checked_add(time.number("nanos").unwrap_or(0) / 1_000_000)
}

fn text_part(text: Option<&str>, parts: &mut Vec<Value>) {
    if let Some(text) = text.filter(|text| !text.is_empty()) {
        parts.push(json!({"text":text}));
    }
}

fn call_info<'a>(call: &Message<'a>) -> Option<(&'a str, &'a str)> {
    Some((call.text_or_tag("id", 1)?, call.text_or_tag("name", 2)?))
}

fn signed(mut part: Value, signature: Option<&[u8]>) -> Value {
    if let Some(signature) = signature {
        part["thoughtSignature"] = json!(STANDARD.encode(signature));
    }
    part
}

fn tool_response(step: &Message<'_>) -> Option<Value> {
    if let Some(error) = step.named("error") {
        if let Some(message) = error
            .text("full_error")
            .or_else(|| error.text("short_error"))
        {
            // The journal stores the cause without the context that the planner adds.
            let stage = if message.starts_with("invalid arguments:")
                || message.starts_with("unknown tool:")
            {
                "validation"
            } else {
                "execution"
            };
            return Some(json!({"error":format!("Encountered error in tool {stage}: {message}")}));
        }
    }
    let output = step.named("generic")?.named("result")?.text("result")?;
    Some(json!({"output":output}))
}

fn body(idx: i64, payload: &[u8], decoder: &Decoder) -> Result<Value, String> {
    let step = decoder.step(payload)?;
    let metadata = step.named("metadata");
    let created = timestamp(metadata.as_ref().and_then(|m| m.named("created_at")));
    let finished = timestamp(metadata.as_ref().and_then(|m| m.named("completed_at")));
    let mut parts = Vec::new();
    let status = step.number("status").unwrap_or_default();
    let mut stop = None;
    let mut instance = "";
    let mut tool_name = "";
    let mut trajectory = "";
    let (kind, role) = match step.number("type") {
        Some(14) => {
            let prompt = step
                .named("user_input")
                .ok_or("Antigravity user input has no payload")?;
            text_part(prompt.text("user_response"), &mut parts);
            for media in prompt.repeated("media") {
                if let (Some(mime), Some(data)) = (
                    media.text_or_tag("mime_type", 1),
                    media.bytes_or_tag("inline_data", 2),
                ) {
                    parts
                        .push(json!({"inlineData":{"mimeType":mime,"data":STANDARD.encode(data)}}));
                }
            }
            ("prompt", "user")
        }
        Some(15) => {
            if let Some(reply) = step.named("planner_response") {
                if let Some(text) = reply.text("response").filter(|text| !text.is_empty()) {
                    parts.push(signed(
                        json!({"text":text}),
                        reply.bytes("thinking_signature"),
                    ));
                }
                stop = reply.number("stop_reason");
                for call in reply.repeated("tool_calls") {
                    let (id, name) =
                        call_info(&call).ok_or("Antigravity planner call has no id or name")?;
                    let args = call
                        .text_or_tag("arguments_json", 3)
                        .and_then(|args| serde_json::from_str::<Value>(args).ok())
                        .unwrap_or_else(|| json!({}));
                    parts.push(signed(
                        json!({"functionCall":{"id":id,"name":name,"args":args}}),
                        call.bytes_or_tag("thinking_signature", 7),
                    ));
                }
            }
            ("model", "model")
        }
        Some(132) => {
            let call = metadata.as_ref().and_then(|m| m.named("tool_call"));
            if let Some((id, name)) = call.as_ref().and_then(call_info) {
                instance = id;
                tool_name = name;
                trajectory = metadata
                    .as_ref()
                    .and_then(|m| m.named("source_trajectory_step_info"))
                    .and_then(|source| source.text("trajectory_id"))
                    .unwrap_or_default();
                if let Some(response) = tool_response(&step) {
                    parts.push(
                        json!({"functionResponse":{"id":id,"name":name,"response":response}}),
                    );
                }
            }
            ("tool", "user")
        }
        Some(23) => {
            text_part(
                step.named("checkpoint")
                    .and_then(|c| c.text("session_summary")),
                &mut parts,
            );
            ("checkpoint", "system")
        }
        _ => ("other", "system"),
    };
    // Include a seal over the exact stored bytes, even where an edit changes an
    // agent field this reader does not display. The runner compares the body seal.
    Ok(json!({
        "id":mid(idx), "role":role, "parts":parts, "kind":kind,
        "stepDigest":format!("{:x}", Sha256::digest(payload)),
        "status":status, "createdAt":created, "finishedAt":finished,
        "stopReason":stop, "toolCallId":instance, "toolName":tool_name, "trajectoryId":trajectory,
    }))
}

// The agent's step status values (its `CortexStepStatus`), as Antigravity 1.5.29 numbers
// them. A step in progress is GENERATING (a model reply still streaming) or PENDING,
// RUNNING, WAITING or QUEUED (a tool call not yet answered); the agent rewrites such a
// row in place until it gives the row one of the final values below.
pub(super) const STEP_DONE: u64 = 3;
pub(super) const STEP_INVALID: u64 = 4;
const STEP_CLEARED: u64 = 5;
const STEP_CANCELED: u64 = 6;
pub(super) const STEP_ERROR: u64 = 7;
const STEP_INTERRUPTED: u64 = 12;
const FINAL: [u64; 6] = [
    STEP_DONE,
    STEP_INVALID,
    STEP_CLEARED,
    STEP_CANCELED,
    STEP_ERROR,
    STEP_INTERRUPTED,
];

/// Whether the agent has finished writing the step: its status is final, so the row's
/// bytes no longer change unless the agent rewrites its history (a resume or an undo).
pub(super) fn written(body: &Value) -> bool {
    body["status"]
        .as_u64()
        .is_some_and(|status| FINAL.contains(&status))
}

/// Whether the step is a reply the agent threw away: it ran past the output limit, failed or
/// was stopped before it ended. The agent stores such a reply and never sends it again.
pub(super) fn thrown_away(body: &Value) -> bool {
    body["kind"] == "model"
        && body["status"].as_u64().is_some_and(|status| {
            [STEP_INVALID, STEP_CANCELED, STEP_ERROR, STEP_INTERRUPTED].contains(&status)
        })
}

pub(super) fn finished_turn(body: &Value) -> bool {
    body["kind"] == "model"
        && body["status"] == STEP_DONE
        && body["finishedAt"].is_u64()
        && body["stopReason"].is_u64()
        && body["parts"]
            .as_array()
            .is_some_and(|parts| parts.iter().all(|part| part.get("functionCall").is_none()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn recorded_step(name: &str, index: i64) -> Value {
        // These steps come from Antigravity 1.5.29 end-to-end tests with a local upstream.
        // Keep only tested fields, leaving out paths, credentials and timing data.
        // The descriptor fragments retain the agent's field names and numbers.
        let fixture: Value =
            serde_json::from_str(include_str!("history/agent-1.5.29-steps.json")).unwrap();
        let decode = |value: &Value| STANDARD.decode(value.as_str().unwrap()).unwrap();
        let descriptors = fixture["descriptors"]
            .as_array()
            .unwrap()
            .iter()
            .map(decode)
            .collect::<Vec<_>>()
            .join(&0);
        body(
            index,
            &decode(&fixture[name]),
            &Decoder::from_binary(&descriptors).unwrap(),
        )
        .unwrap()
    }

    #[test]
    fn antigravity_history_projects_recorded_call_arguments() {
        let entry = recorded_step("call", 1);
        assert_eq!(entry["id"], "step-1");
        assert_eq!(
            entry["stepDigest"],
            "a62d8355d601a3154e80cdfd950721bf5dbaf990bf434f98d79fd478b08aa66c"
        );
        assert_eq!(
            entry["parts"][0]["functionCall"],
            json!({
                "id":"ad4082a6-309e-4a4c-b214-9fe8b2b1c34d","name":"manage_task","args":{"Action":"list"}
            })
        );
    }

    #[test]
    fn antigravity_history_projects_recorded_part_signatures() {
        let call = recorded_step("call", 1);
        let reply = recorded_step("reply", 5);
        assert_eq!(call["parts"][0]["thoughtSignature"], "YWd5U2lnU2luZ2xl");
        assert_eq!(
            reply["parts"],
            json!([{"text":"Stand-in final response.","thoughtSignature":"YWd5U2lnRmluYWw="}])
        );
    }

    #[test]
    fn antigravity_history_projects_recorded_tool_errors() {
        let denied = recorded_step("denied", 2);
        let invalid = recorded_step("invalid", 4);
        assert_eq!(
            denied["parts"],
            json!([{"functionResponse":{
                "id":"ad4082a6-309e-4a4c-b214-9fe8b2b1c34d", "name":"manage_task",
                "response":{"error":"Encountered error in tool execution: tool call denied by pre-tool hook: manage_task is disabled; there are no tools in this plan"}
            }}])
        );
        assert_eq!(
            invalid["parts"],
            json!([{"functionResponse":{
                "id":"60577a32-c60d-42d1-98c6-b06ac87b4b41", "name":"mcp_thalamus_echo",
                "response":{"error":"Encountered error in tool validation: unknown tool: \"mcp_thalamus_echo\" — check spelling"}
            }}])
        );
    }

    #[test]
    fn antigravity_history_projects_recorded_successful_tool_output() {
        let success = recorded_step("success", 4);
        assert_eq!(
            success["parts"],
            json!([{"functionResponse":{
                "id":"30cf7495-ce8c-4e29-a706-81df02b9296f", "name":"mcp_thalamus_echo",
                "response":{"output":"ECHO_RECOVERED"}
            }}])
        );
    }

    #[test]
    fn antigravity_history_projects_recorded_inline_image() {
        let prompt = recorded_step("prompt", 0);
        assert_eq!(
            prompt["parts"],
            json!([
                {"text":"ANTIGRAVITY_TOOL_CASE"},
                {"inlineData":{"mimeType":"image/png","data":"iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNkYPhfDwAChwGA60e6kgAAAABJRU5ErkJggg=="}}
            ])
        );
    }

    fn prompt(text: &[u8]) -> Vec<u8> {
        // The synthetic executable descriptor deliberately chooses different field
        // numbers than the agent. A decoder with compiled-in tags cannot pass.
        assert!(text.len() < 125);
        [
            [
                0xd8,
                1,
                14,
                0xe0,
                1,
                3,
                0xea,
                1,
                (2 + text.len()) as u8,
                0x72,
                text.len() as u8,
            ]
            .as_slice(),
            text,
        ]
        .concat()
    }

    #[test]
    fn antigravity_history_reads_exact_points_and_bounded_pages_with_byte_seals() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("synthetic.db");
        let db = Connection::open(&path).unwrap();
        db.execute(
            "CREATE TABLE steps(idx INTEGER PRIMARY KEY, step_payload BLOB NOT NULL)",
            [],
        )
        .unwrap();
        for idx in 0..=PAGE {
            db.execute(
                "INSERT INTO steps VALUES (?1, ?2)",
                (idx as i64, prompt(b"original")),
            )
            .unwrap();
        }
        let journal = Journal::new(path, Arc::new(descriptor::synthetic_decoder()));
        let first = journal.page(-1).unwrap();
        assert_eq!(first.len(), PAGE);
        assert_eq!(journal.page(first.last().unwrap().0).unwrap().len(), 1);
        let held = journal
            .messages(&["step-0", "step-9", "step-9999", "9"])
            .unwrap();
        assert_eq!(held.len(), 2);
        assert_eq!(held["step-9"]["parts"][0]["text"], "original");

        let seal = crate::runner::store::harness_content::entry_digest(&held["step-0"]);
        db.execute(
            "UPDATE steps SET step_payload=?1 WHERE idx=0",
            [prompt(b"edited")],
        )
        .unwrap();
        let changed = journal.point(0).unwrap().unwrap();
        assert_ne!(
            crate::runner::store::harness_content::entry_digest(&changed),
            seal
        );
        assert!(crate::runner::store::harness_content::served_if_unchanged(
            crate::compaction::GEMINI_SERIALIZER_PROFILE,
            false,
            &changed,
            &seal,
        )
        .unwrap()
        .is_none());
    }
}
