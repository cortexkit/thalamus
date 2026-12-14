//! Point reads and bounded step pages from the agent's read-only SQLite journal.

use super::descriptor::{self, Decoder, Message};
use crate::runner::store::harness_content::HarnessContent;
use rusqlite::{Connection, OpenFlags, OptionalExtension};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub(super) const PAGE: usize = 32;
const MAX_STEP: i64 = 16 * 1024 * 1024;

pub(super) fn path(home: &Path, id: uuid::Uuid) -> PathBuf {
    home.join(".gemini/antigravity-cli/conversations")
        .join(format!("{id}.db"))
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
    decoder: Arc<Decoder>,
}

impl Journal {
    pub fn new(file: PathBuf, decoder: Arc<Decoder>) -> Self {
        Self { file, decoder }
    }

    fn open(&self) -> Result<Option<Connection>, String> {
        if !self.file.try_exists().map_err(|error| error.to_string())? {
            return Ok(None);
        }
        let connection = Connection::open_with_flags(
            &self.file,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .map_err(|error| error.to_string())?;
        connection
            .busy_timeout(std::time::Duration::from_secs(2))
            .map_err(|error| error.to_string())?;
        // A newly opened ACP session can have a database before its first step.
        if connection
            .query_row(
                "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='steps'",
                [],
                |_| Ok(()),
            )
            .optional()
            .map_err(|error| error.to_string())?
            .is_none()
        {
            return Ok(None);
        }
        Ok(Some(connection))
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
        let mut found = Vec::new();
        while let Some(row) = cursor.next().map_err(|error| error.to_string())? {
            let idx: i64 = row.get(0).map_err(|error| error.to_string())?;
            let payload = row
                .get_ref(1)
                .ok()
                .and_then(|value| value.as_blob().ok())
                .ok_or_else(|| format!("Antigravity step {idx} payload is missing or oversized"))?;
            found.push((idx, body(idx, payload, &self.decoder)?));
        }
        Ok(found)
    }

    pub fn point(&self, idx: i64) -> Result<Option<Value>, String> {
        Ok(self
            .select("WHERE idx = ?1", [idx])?
            .pop()
            .map(|(_, body)| body))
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
                found.insert(id.to_owned(), body(idx, payload, &self.decoder)?);
            }
        }
        Ok(found)
    }

    fn profile(&self) -> &'static str {
        crate::compaction::GEMINI_SERIALIZER_PROFILE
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
    Some((call.call_text("id", 1)?, call.call_text("name", 2)?))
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
            ("prompt", "user")
        }
        Some(15) => {
            if let Some(reply) = step.named("planner_response") {
                text_part(reply.text("response"), &mut parts);
                stop = reply.number("stop_reason");
                for call in reply.repeated("tool_calls") {
                    let (id, name) =
                        call_info(&call).ok_or("Antigravity planner call has no id or name")?;
                    let args = call
                        .call_text("arguments_json", 3)
                        .and_then(|args| serde_json::from_str::<Value>(args).ok())
                        .unwrap_or_else(|| json!({}));
                    parts.push(json!({"functionCall":{"id":id,"name":name,"args":args}}));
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
                let output = step
                    .named("generic")
                    .and_then(|g| g.named("result"))
                    .and_then(|result| result.text("result"));
                if let Some(output) = output {
                    parts.push(json!({"functionResponse":{"id":id,"name":name,"response":{"output":output}}}));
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

pub(super) fn finished_turn(body: &Value) -> bool {
    body["kind"] == "model"
        && body["status"] == 3
        && body["finishedAt"].is_u64()
        && body["stopReason"].is_u64()
        && body["parts"]
            .as_array()
            .is_some_and(|parts| parts.iter().all(|part| part.get("functionCall").is_none()))
}

#[cfg(test)]
mod tests {
    use super::*;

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
