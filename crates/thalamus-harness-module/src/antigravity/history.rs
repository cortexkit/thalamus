//! Point reads and bounded step pages from the agent's read-only SQLite journal.
//!
//! Every read leaves out what a restart left behind: the prompt that made the agent go on
//! ([`super::resume`]) with the agent's notice after it, and a model step the restart cut.
//! It leaves out a reply that the agent threw away, too, unless readers had it before.
//! They stay in the agent's journal, but no reader learns that they are there.

use super::descriptor::{self, Decoder, Message};
use super::layouts::Layouts;
use super::prompt_text;
use super::resume;
use crate::neutral::antigravity::StepNames;
use crate::runner::step_pictures::StepPictures;
use crate::runner::store::harness_content::HarnessContent;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use rusqlite::{Connection, OpenFlags, OptionalExtension};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeSet, HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};

pub(super) const PAGE: usize = 32;
const MAX_STEP: i64 = 16 * 1024 * 1024;
/// The agent's type of a step holding a message that a person or the runner sent.
const PROMPT_STEP: u64 = 14;
/// The agent's type of a step holding a model's reply.
const MODEL_STEP: i64 = 15;
/// The agent's type of a step holding a tool's result.
const TOOL_STEP: u64 = 132;
const CONVERSATIONS: &str = ".gemini/antigravity-cli/conversations";

mod kept;
pub(super) mod pictures;
pub(super) use kept::Kept;
#[cfg(test)]
mod thinking_tests;

pub(super) fn path(home: &Path, id: uuid::Uuid) -> PathBuf {
    home.join(CONVERSATIONS).join(format!("{id}.db"))
}

/// Whether the agent ever stored a step in a conversation of the chat folder `folder`, or
/// this module saved one.
pub(super) fn holds_steps(folder: &Path) -> Result<bool, String> {
    let text = |error: std::io::Error| error.to_string();
    if folder.is_dir() {
        for entry in std::fs::read_dir(folder).map_err(text)? {
            if kept::is_file(&entry.map_err(text)?.file_name()) {
                return Ok(true);
            }
        }
    }
    let conversations = super::process::home(folder).join(CONVERSATIONS);
    let entries = match std::fs::read_dir(conversations) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        entries => entries.map_err(text)?,
    };
    for entry in entries {
        let path = entry.map_err(text)?.path();
        if path.extension().is_none_or(|extension| extension != "db") {
            continue;
        }
        let Some(steps) = open_steps(&path)? else {
            continue;
        };
        let holds = steps.query_row("SELECT EXISTS(SELECT 1 FROM steps)", [], |row| row.get(0));
        if holds.map_err(|error| error.to_string())? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The chat's own folder, which holds the agent's home and with it the step database
/// `journal` ([`path`]).
pub(super) fn chat_folder(journal: &Path) -> Option<&Path> {
    journal
        .parent()
        .filter(|dir| dir.ends_with(CONVERSATIONS))?
        .ancestors()
        .nth(4)
}

/// The id of step `idx` in a chat that didn't leave closed messages behind on its way here.
#[cfg(test)]
pub(super) fn mid(idx: i64) -> String {
    StepNames::plain().mid(idx)
}

/// Reads what a restart left behind in a session: the ids of its triggers and the
/// [`left_out_key`]s of its cut model steps, as the session's record holds them.
pub(super) type LeftOut = Arc<dyn Fn() -> Result<BTreeSet<String>, String> + Send + Sync>;

/// The name a reply, or a step of a cut attempt, is left out under. Its place in the journal
/// alone doesn't name it: had the agent never stored it, another step would take that place.
pub(super) fn left_out_key(body: &Value) -> Option<String> {
    Some(format!("{}@{}", body["id"].as_str()?, body["createdAt"]))
}

/// The agent's step type of its own notice, which it stores right after the first prompt
/// that follows a resume.
const NOTICE_STEP: u64 = 101;
/// The agent's step type of an error it reports, as when its model request broke off.
const ERROR_STEP: u64 = 17;

/// A stored step as read, before what a restart left behind is taken out.
struct Stored {
    idx: i64,
    kind: u64,
    body: Value,
    /// The model's thinking, which the body can't hold ([`Journal::thinking_of`]).
    thinking: Option<String>,
    /// The pictures that the step names, in stored order.
    pictures: Vec<pictures::Mark>,
    external_prompt_images: usize,
}

/// The thinking of the model steps whose bodies were read last. Whoever reads a page of bodies
/// asks for the thinking of each right after, and to open the step database for one step takes
/// longer than to read the whole page.
#[derive(Default)]
struct Thoughts {
    /// By the digest of the step's payload.
    held: HashMap<String, Option<String>>,
    /// The digests, the oldest first.
    order: VecDeque<String>,
    bytes: usize,
}

impl Thoughts {
    const STEPS: usize = 512;
    const BYTES: usize = 1024 * 1024;

    fn hold(&mut self, digest: &str, thinking: Option<String>) {
        if self.held.contains_key(digest) {
            return;
        }
        self.bytes += thinking.as_ref().map_or(0, String::len);
        self.held.insert(digest.to_owned(), thinking);
        self.order.push_back(digest.to_owned());
        while self.order.len() > Self::STEPS || self.bytes > Self::BYTES {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            let dropped = self.held.remove(&oldest).flatten();
            self.bytes -= dropped.map_or(0, |text| text.len());
        }
    }
}

/// A stored step for the gateway, which has to know the pictures a request holds for it.
pub(super) struct Sent {
    pub idx: i64,
    pub body: Value,
    pub pictures: Vec<pictures::Mark>,
}

pub(crate) struct Journal {
    file: PathBuf,
    /// The saved copy of steps the agent may since have emptied.
    kept: PathBuf,
    decoder: Arc<Decoder>,
    left_out: LeftOut,
    names: StepNames,
    thoughts: Mutex<Thoughts>,
}

impl Journal {
    /// The steps in `file`, whose ids in the chat are `names`.
    pub(super) fn new(file: PathBuf, decoder: Arc<Decoder>, names: StepNames) -> Self {
        Self {
            kept: kept::file(&file),
            file,
            decoder,
            names,
            left_out: Arc::new(|| Ok(BTreeSet::new())),
            thoughts: Mutex::default(),
        }
    }

    /// Leave out what `left_out` names. It is asked only when a read meets a step that could
    /// be one of them.
    pub fn leaving_out(mut self, left_out: LeftOut) -> Self {
        self.left_out = left_out;
        self
    }

    /// How the chat names this conversation's steps.
    pub fn names(&self) -> &StepNames {
        &self.names
    }

    fn open(&self) -> Result<Option<Connection>, String> {
        open_steps(&self.file)
    }

    /// The body of one stored step, from its saved payload if the agent emptied it. A step
    /// emptied before it was saved stays the placeholder, which no reader takes for the
    /// original: its digest differs from the one recorded when the step was stored.
    fn row(&self, saved: &kept::Saved<'_>, idx: i64, payload: &[u8]) -> Result<Stored, String> {
        let read = |payload: &[u8]| -> Result<Stored, String> {
            let step = self.decoder.step(payload)?;
            let body = body(self.names.mid(idx), payload, &step)?;
            let (pictures, external_prompt_images) = pictures::marks(&step, idx);
            Ok(Stored {
                idx,
                kind: step.number("type").unwrap_or_default(),
                thinking: thinking(&step),
                pictures,
                external_prompt_images,
                body,
            })
        };
        let stored = read(payload)?;
        if stored.body["status"] != STEP_CLEARED {
            return Ok(stored);
        }
        match saved.payload(idx)? {
            Some(original) => read(&original),
            None => Ok(stored),
        }
    }

    /// The steps of `found` that readers see.
    fn shown(
        &self,
        connection: &Connection,
        saved: &kept::Saved<'_>,
        found: Vec<Stored>,
    ) -> Result<Vec<Stored>, String> {
        let left_out = if found.iter().any(may_be_left_out) {
            (self.left_out)()?
        } else {
            BTreeSet::new()
        };
        let mut shown = Vec::with_capacity(found.len());
        for step in found {
            let hidden = !left_out.is_empty()
                && if step.kind == NOTICE_STEP {
                    self.at(connection, saved, step.idx - 1)?
                        .is_some_and(|before| is_trigger(&before.body, &left_out))
                } else {
                    is_trigger(&step.body, &left_out)
                        || (of_a_cut_attempt(&step)
                            && left_out_key(&step.body).is_some_and(|key| left_out.contains(&key)))
                };
            if !hidden {
                shown.push(step);
            }
        }
        Ok(shown)
    }

    /// Step `idx` as it is stored, left out or not.
    fn at(
        &self,
        connection: &Connection,
        saved: &kept::Saved<'_>,
        idx: i64,
    ) -> Result<Option<Stored>, String> {
        Ok(self
            .stored(connection, saved, "WHERE idx = ?1", [idx])?
            .pop())
    }

    /// Whether the journal holds every step between `after` and `before`, and readers see
    /// none of them.
    pub(super) fn all_left_out_between(&self, after: i64, before: i64) -> Result<bool, String> {
        if before == after + 1 {
            return Ok(true);
        }
        let Some(connection) = self.open()? else {
            return Ok(false);
        };
        let saved = kept::Saved::new(&self.kept);
        let steps = self.stored(
            &connection,
            &saved,
            "WHERE idx > ?1 AND idx < ?2 ORDER BY idx",
            [after, before],
        )?;
        Ok(
            i64::try_from(steps.len()).is_ok_and(|count| count == before - after - 1)
                && self.shown(&connection, &saved, steps)?.is_empty(),
        )
    }

    /// What the model request that a stop cut left behind, newest first, each with its
    /// [`left_out_key`]: the part of a reply the agent had received and, when its connection
    /// to the gateway broke before the agent itself went, the error it stored for that. The
    /// agent sends neither to the model.
    pub(super) fn cut_attempt(&self) -> Result<Vec<(i64, String)>, String> {
        let mut found = Vec::new();
        let Some(connection) = self.open()? else {
            return Ok(found);
        };
        let saved = kept::Saved::new(&self.kept);
        let mut before = i64::MAX;
        loop {
            let steps = self.select(&connection, &saved, NEWEST_FIRST, before, -1, PAGE)?;
            let full = steps.len() == PAGE;
            for step in steps {
                before = step.idx;
                if of_a_cut_attempt(&step) {
                    let key = left_out_key(&step.body).ok_or("a stored step has no id")?;
                    found.push((step.idx, key));
                } else if matches!(
                    step.body["kind"].as_str(),
                    Some("prompt" | "model" | "tool")
                ) {
                    return Ok(found);
                }
            }
            if !full {
                return Ok(found);
            }
        }
    }

    /// The newest prompt, reply or tool step.
    pub(super) fn newest_sent(&self) -> Result<Option<(i64, Value)>, String> {
        let mut rows = self.newest(PAGE)?;
        rows.reverse();
        while let Some(oldest) = rows.last().map(|(idx, _)| *idx) {
            if let Some(found) = rows
                .into_iter()
                .find(|(_, row)| matches!(row["kind"].as_str(), Some("prompt" | "model" | "tool")))
            {
                return Ok(Some(found));
            }
            rows = self.before(oldest, -1)?;
        }
        Ok(None)
    }

    /// The calls of the newest reply after step `start` that have no stored result.
    pub(super) fn unanswered_calls(&self, start: i64) -> Result<Vec<String>, String> {
        let mut answered = BTreeSet::new();
        let mut before = i64::MAX;
        loop {
            let rows = self.before(before, start)?;
            let Some(oldest) = rows.last().map(|(idx, _)| *idx) else {
                return Ok(Vec::new());
            };
            for (_, row) in rows {
                let parts = row["parts"].as_array().into_iter().flatten();
                match row["kind"].as_str() {
                    Some("tool") => answered.extend(
                        parts
                            .filter_map(|part| part["functionResponse"]["id"].as_str())
                            .chain(crate::neutral::antigravity::answered_nothing(&row))
                            .map(str::to_owned),
                    ),
                    Some("model") => {
                        return Ok(parts
                            .filter_map(|part| part["functionCall"]["id"].as_str())
                            .filter(|call| !answered.contains(*call))
                            .map(str::to_owned)
                            .collect())
                    }
                    Some("prompt") => return Ok(Vec::new()),
                    _ => {}
                }
            }
            before = oldest;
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

    fn stored(
        &self,
        connection: &Connection,
        saved: &kept::Saved<'_>,
        predicate: &str,
        args: impl rusqlite::Params,
    ) -> Result<Vec<Stored>, String> {
        let query = format!("SELECT idx, CASE WHEN length(step_payload) <= {MAX_STEP} THEN step_payload END FROM steps {predicate}");
        let mut query = connection
            .prepare_cached(&query)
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
            found.push(self.row(saved, idx, payload)?);
        }
        Ok(found)
    }

    /// Up to `count` steps that readers see, read in the order of `predicate` from step
    /// `from` on. `predicate` takes the step to go on from, `bound` and a limit.
    fn select(
        &self,
        connection: &Connection,
        saved: &kept::Saved<'_>,
        predicate: &str,
        mut from: i64,
        bound: i64,
        count: usize,
    ) -> Result<Vec<Stored>, String> {
        let mut found = Vec::new();
        loop {
            let wanted = count - found.len();
            let steps = self.stored(
                connection,
                saved,
                predicate,
                [from, bound, i64::try_from(wanted).unwrap_or(i64::MAX)],
            )?;
            let last = steps.last().map(|step| step.idx);
            let more = steps.len() == wanted;
            found.extend(self.shown(connection, saved, steps)?);
            match last {
                Some(last) if more && found.len() < count => from = last,
                _ => return Ok(found),
            }
        }
    }

    /// [`Self::select`] on a connection of its own, for a reader of the steps' bodies.
    fn bodies(
        &self,
        predicate: &str,
        from: i64,
        bound: i64,
        count: usize,
    ) -> Result<Vec<(i64, Value)>, String> {
        let steps = self.steps(predicate, from, bound, count)?;
        Ok(steps
            .into_iter()
            .map(|step| (step.idx, step.body))
            .collect())
    }

    fn steps(
        &self,
        predicate: &str,
        from: i64,
        bound: i64,
        count: usize,
    ) -> Result<Vec<Stored>, String> {
        let Some(connection) = self.open()? else {
            return Ok(Vec::new());
        };
        let saved = kept::Saved::new(&self.kept);
        self.select(&connection, &saved, predicate, from, bound, count)
    }

    /// [`Self::page`], with the pictures that each step names.
    pub(super) fn sent_page(&self, after: i64) -> Result<Vec<Sent>, String> {
        let steps = self.steps(IN_ORDER, after, i64::MAX, PAGE)?;
        Ok(steps.into_iter().map(Sent::from).collect())
    }

    /// [`Self::before`], with the pictures that each step names.
    pub(super) fn sent_before(&self, before: i64, floor: i64) -> Result<Vec<Sent>, String> {
        let steps = self.steps(NEWEST_FIRST, before, floor, PAGE)?;
        Ok(steps.into_iter().map(Sent::from).collect())
    }

    pub fn point(&self, idx: i64) -> Result<Option<Value>, String> {
        let Some(connection) = self.open()? else {
            return Ok(None);
        };
        let saved = kept::Saved::new(&self.kept);
        let step = self.at(&connection, &saved, idx)?;
        Ok(self
            .shown(&connection, &saved, step.into_iter().collect())?
            .pop()
            .map(|step| step.body))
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

    /// The thinking stored in step `idx`, whose exact bytes `digest` seals, from its saved
    /// payload if the agent emptied it. Read apart from the body, which can't gain a member
    /// ([`Self::response_id`]).
    fn thinking_of(&self, idx: i64, digest: &str) -> Result<Option<String>, String> {
        let Some(payload) = self.sealed_payload(idx, digest)? else {
            return Ok(None);
        };
        Ok(thinking(&self.decoder.step(&payload)?))
    }

    fn stored_payload(&self, idx: i64) -> Result<Option<Vec<u8>>, String> {
        let Some(connection) = self.open()? else {
            return Ok(None);
        };
        connection
            .query_row(
                "SELECT step_payload FROM steps WHERE idx=?1 AND length(step_payload)<=?2",
                [idx, MAX_STEP],
                |row| row.get(0),
            )
            .optional()
            .map_err(|error| error.to_string())
    }

    /// The payload of step `idx` whose SHA-256 is `digest`: the stored one, or the saved one
    /// if the agent emptied the step.
    fn sealed_payload(&self, idx: i64, digest: &str) -> Result<Option<Vec<u8>>, String> {
        let sealed = |payload: &Vec<u8>| format!("{:x}", Sha256::digest(payload)) == digest;
        match self.stored_payload(idx)? {
            Some(payload) if sealed(&payload) => Ok(Some(payload)),
            Some(_) => Ok(kept::Saved::new(&self.kept).payload(idx)?.filter(sealed)),
            None => Ok(None),
        }
    }

    /// The payload that step `idx` is read from: the stored one, or the saved one if the agent
    /// emptied the step.
    fn newest_payload(&self, idx: i64) -> Result<Option<Vec<u8>>, String> {
        let Some(payload) = self.stored_payload(idx)? else {
            return Ok(None);
        };
        if self.decoder.step(&payload)?.number("status") != Some(STEP_CLEARED) {
            return Ok(Some(payload));
        }
        kept::Saved::new(&self.kept).payload(idx)
    }

    /// How many model steps the agent finished after step `after` and before step `before`.
    /// One it emptied later was finished before that.
    pub(super) fn model_steps(&self, after: i64, before: i64) -> Result<u64, String> {
        let Some(connection) = self.open()? else {
            return Ok(0);
        };
        connection
            .query_row(
                "SELECT count(*) FROM steps WHERE idx>?1 AND idx<?2 AND step_type=?3 AND status IN (?4,?5)",
                [after, before, MODEL_STEP, STEP_DONE as i64, STEP_CLEARED as i64],
                |row| row.get::<_, i64>(0),
            )
            .map(i64::unsigned_abs)
            .map_err(|error| error.to_string())
    }

    pub fn page(&self, after: i64) -> Result<Vec<(i64, Value)>, String> {
        self.bodies(IN_ORDER, after, i64::MAX, PAGE)
    }

    /// Walk a rebuilt journal in display order. This cursor owns its database
    /// and has no window to keep for the next request.
    pub(crate) fn kept_part_rows(
        &self,
    ) -> Result<impl Iterator<Item = Result<(Value, usize), String>> + '_, String> {
        let connection = self
            .open()?
            .ok_or("the part's journal has no steps table")?;
        let saved = kept::Saved::new(&self.kept);
        let mut after = -1;
        let mut done = false;
        Ok(std::iter::from_fn(move || {
            while !done {
                match self.select(&connection, &saved, IN_ORDER, after, i64::MAX, 1) {
                    Ok(mut rows) => match rows.pop() {
                        Some(step) => {
                            after = step.idx;
                            if !(discarded(&step.body)
                                || step.body["kind"] == "model" && !written(&step.body))
                            {
                                return Some(Ok((step.body, step.external_prompt_images)));
                            }
                        }
                        None => done = true,
                    },
                    Err(error) => {
                        done = true;
                        return Some(Err(error));
                    }
                }
            }
            None
        }))
    }

    pub fn newest(&self, count: usize) -> Result<Vec<(i64, Value)>, String> {
        let mut rows = self.bodies(NEWEST_FIRST, i64::MAX, -1, count.min(PAGE))?;
        rows.reverse();
        Ok(rows)
    }

    /// Only one page of raw steps, even if a stopped turn left many hidden steps.
    pub(super) fn restored_tail(
        &self,
    ) -> Result<Option<(String, Value)>, thalamus_harness::read_surface::ReadError> {
        use thalamus_harness::read_surface::ReadError;
        let Some(connection) = self.open().map_err(|_| ReadError::TransportUnavailable)? else {
            return Err(ReadError::Unsupported);
        };
        let saved = kept::Saved::new(&self.kept);
        const LIMIT: i64 = 8;
        let raw = self
            .stored(&connection, &saved, NEWEST_FIRST, [i64::MAX, -1, LIMIT])
            .map_err(|_| ReadError::TransportUnavailable)?;
        let exhausted = raw.len() < LIMIT as usize;
        let mut shown = self
            .shown(&connection, &saved, raw)
            .map_err(|_| ReadError::Unsupported)?
            .into_iter();
        match shown.next() {
            Some(step) if step.pictures.is_empty() => {
                Ok(Some((self.names.mid(step.idx), step.body)))
            }
            Some(_) => Err(ReadError::Unsupported),
            None if exhausted => Ok(None),
            None => Err(ReadError::Unsupported),
        }
    }

    pub fn before(&self, before: i64, floor: i64) -> Result<Vec<(i64, Value)>, String> {
        self.bodies(NEWEST_FIRST, before, floor, PAGE)
    }
}

/// The model's thinking in `step`.
fn thinking(step: &Message<'_>) -> Option<String> {
    step.named("planner_response")
        .and_then(|reply| reply.text("thinking"))
        .filter(|text| !text.is_empty())
        .map(str::to_owned)
}

impl From<Stored> for Sent {
    fn from(step: Stored) -> Self {
        Self {
            idx: step.idx,
            body: step.body,
            pictures: step.pictures,
        }
    }
}

const IN_ORDER: &str = "WHERE idx > ?1 AND idx < ?2 ORDER BY idx LIMIT ?3";
const NEWEST_FIRST: &str = "WHERE idx < ?1 AND idx > ?2 ORDER BY idx DESC LIMIT ?3";

fn is_trigger(body: &Value, left_out: &BTreeSet<String>) -> bool {
    trigger(body).is_some_and(|id| left_out.contains(id))
}

/// The id a prompt step names when it holds nothing but a trigger's text.
fn trigger(body: &Value) -> Option<&str> {
    let [part] = body["parts"].as_array()?.as_slice() else {
        return None;
    };
    (body["kind"] == "prompt")
        .then(|| resume::id(part["text"].as_str()?))
        .flatten()
}

fn may_be_left_out(step: &Stored) -> bool {
    step.kind == NOTICE_STEP || trigger(&step.body).is_some() || of_a_cut_attempt(step)
}

/// Whether a model request that broke off can have left the step: a reply still arriving or
/// thrown away, or the agent's report of the error. The agent's report is ordinary history
/// anywhere but at the end of a cut turn ([`Journal::cut_attempt`]).
fn of_a_cut_attempt(step: &Stored) -> bool {
    step.kind == ERROR_STEP
        || thrown_away(&step.body)
        || (step.body["kind"] == "model" && !written(&step.body))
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
    names: StepNames,
) -> Result<Arc<dyn HarnessContent>, String> {
    let layouts = Layouts::beside(file);
    let decoder = descriptor::recorded(executable, version, sha256, layouts.as_ref())?;
    Ok(Arc::new(Reader::new(Journal::new(
        file.to_path_buf(),
        decoder,
        names,
    ))))
}

/// The journal as the runner reads it, which says what to leave out before each use.
struct Reader {
    journal: Journal,
    left_out: Arc<RwLock<BTreeSet<String>>>,
}

impl Reader {
    fn new(journal: Journal) -> Self {
        let left_out = Arc::new(RwLock::new(BTreeSet::new()));
        let current = left_out.clone();
        Self {
            journal: journal.leaving_out(Arc::new(move || {
                Ok(current.read().unwrap_or_else(|p| p.into_inner()).clone())
            })),
            left_out,
        }
    }
}

impl HarnessContent for Reader {
    fn leaves_out(&self) -> bool {
        true
    }

    fn leave_out(&self, excluded: BTreeSet<String>) {
        *self.left_out.write().unwrap_or_else(|p| p.into_inner()) = excluded;
    }

    fn messages(&self, mids: &[&str]) -> Result<HashMap<String, Value>, String> {
        self.journal.messages(mids)
    }

    fn profile(&self) -> &'static str {
        self.journal.profile()
    }

    fn thinking(&self, message: &Value) -> Result<Option<String>, String> {
        self.journal.thinking(message)
    }

    fn step_pictures(&self, message: &Value) -> Result<Option<StepPictures>, String> {
        self.journal.step_pictures(message)
    }

    fn step_picture(&self, mid: &str, place: usize) -> Result<Option<Vec<u8>>, String> {
        self.journal.step_picture(mid, place)
    }

    fn transcript_after(
        &self,
        after: Option<&str>,
    ) -> Result<Option<Vec<crate::runner::store::harness_content::Row>>, String> {
        self.journal.transcript_after(after)
    }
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
        let saved = kept::Saved::new(&self.kept);
        let mut steps = Vec::with_capacity(mids.len());
        for idx in mids.iter().filter_map(|id| self.names.index(id)) {
            steps.extend(self.at(&tx, &saved, idx)?);
        }
        let shown = self.shown(&tx, &saved, steps)?;
        let mut thoughts = self.thoughts.lock().unwrap_or_else(|p| p.into_inner());
        for step in shown {
            if let (Some("model"), Some(digest)) =
                (step.body["kind"].as_str(), step.body["stepDigest"].as_str())
            {
                thoughts.hold(digest, step.thinking);
            }
            found.insert(self.names.mid(step.idx), step.body);
        }
        Ok(found)
    }

    fn profile(&self) -> &'static str {
        crate::compaction::GEMINI_SERIALIZER_PROFILE
    }

    fn thinking(&self, message: &Value) -> Result<Option<String>, String> {
        let step = message["id"].as_str().and_then(|id| self.names.index(id));
        match (step, message["stepDigest"].as_str()) {
            (Some(idx), Some(digest)) => {
                let held = self.thoughts.lock().unwrap_or_else(|p| p.into_inner());
                if let Some(thinking) = held.held.get(digest) {
                    return Ok(thinking.clone());
                }
                drop(held);
                self.thinking_of(idx, digest)
            }
            _ => Ok(None),
        }
    }

    fn step_pictures(&self, message: &Value) -> Result<Option<StepPictures>, String> {
        self.pictures(message)
    }

    fn step_picture(&self, mid: &str, place: usize) -> Result<Option<Vec<u8>>, String> {
        match self.names.index(mid) {
            Some(idx) => self.picture(idx, place),
            None => Ok(None),
        }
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
            Some(mid) => match self.names.index(mid) {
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

/// The body of the step that `payload` holds and `step` decodes, as message `mid`.
fn body(mid: String, payload: &[u8], step: &Message<'_>) -> Result<Value, String> {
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
        Some(PROMPT_STEP) => {
            let prompt = step
                .named("user_input")
                .ok_or("Antigravity user input has no payload")?;
            let text = prompt.text("user_response").map(prompt_text::from_agent);
            text_part(text.as_deref(), &mut parts);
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
        Some(kind) if kind == MODEL_STEP as u64 => {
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
        Some(TOOL_STEP) => {
            let call = metadata.as_ref().and_then(|m| m.named("tool_call"));
            if let Some((id, name)) = call.as_ref().and_then(call_info) {
                instance = id;
                tool_name = name;
                trajectory = metadata
                    .as_ref()
                    .and_then(|m| m.named("source_trajectory_step_info"))
                    .and_then(|source| source.text("trajectory_id"))
                    .unwrap_or_default();
                if let Some(response) = tool_response(step) {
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
        "id":mid, "role":role, "parts":parts, "kind":kind,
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
pub(super) const STEP_CLEARED: u64 = 5;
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

pub(super) fn is_final(status: u64) -> bool {
    FINAL.contains(&status)
}

/// Whether the agent has finished writing the step: its status is final, so the row's
/// bytes no longer change unless the agent rewrites its history (a resume or an undo).
pub(super) fn written(body: &Value) -> bool {
    body["status"].as_u64().is_some_and(is_final)
}

/// Whether the step is a reply the agent threw away: it ran past the output limit, failed or
/// was stopped before it ended. The agent stores such a reply and never sends it again.
pub(super) fn thrown_away(body: &Value) -> bool {
    body["kind"] == "model"
        && body["status"].as_u64().is_some_and(|status| {
            [STEP_INVALID, STEP_CANCELED, STEP_ERROR, STEP_INTERRUPTED].contains(&status)
        })
}

/// Whether a stop ended the reply half way: a person's, or a restart that cut the turn.
pub(super) fn stopped_reply(body: &Value) -> bool {
    body["kind"] == "model" && body["status"] == STEP_CANCELED
}

/// Whether the agent threw the reply away by itself, in the middle of its turn: readers
/// never see it. One a stop ended (canceled) may be a person's, who has read its words. A
/// reply with calls stays in either case, because a tool step can name one of them.
pub(super) fn discarded(body: &Value) -> bool {
    thrown_away(body)
        && body["status"] != STEP_CANCELED
        && body["parts"]
            .as_array()
            .is_some_and(|parts| parts.iter().all(|part| part.get("functionCall").is_none()))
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
pub(super) fn read_step(payload: &[u8], decoder: &Decoder) -> Value {
    let step = decoder.step(payload).unwrap();
    body(mid(0), payload, &step).unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;

    thread_local! {
        /// How many of the agent's picture files this thread has read.
        pub(super) static FILES_READ: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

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
        let decoder = Decoder::from_binary(&descriptors).unwrap();
        let payload = decode(&fixture[name]);
        body(mid(index), &payload, &decoder.step(&payload).unwrap()).unwrap()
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

    /// A call counts as answered only by the step that holds its result, in the turn that
    /// starts at the given step.
    #[test]
    fn antigravity_history_names_the_calls_without_a_result() {
        let fixture: Value =
            serde_json::from_str(include_str!("history/agent-1.5.29-steps.json")).unwrap();
        let decode = |value: &Value| STANDARD.decode(value.as_str().unwrap()).unwrap();
        let descriptors: Vec<_> = fixture["descriptors"]
            .as_array()
            .unwrap()
            .iter()
            .map(decode)
            .collect();
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("recorded.db");
        let db = Connection::open(&path).unwrap();
        db.execute_batch("CREATE TABLE steps(idx INTEGER PRIMARY KEY, step_payload BLOB NOT NULL)")
            .unwrap();
        let put = |idx: i64, name: &str| {
            db.execute(
                "INSERT INTO steps VALUES (?1, ?2)",
                (idx, decode(&fixture[name])),
            )
            .unwrap();
        };
        let decoder = Decoder::from_binary(&descriptors.join(&0)).unwrap();
        let journal = Journal::new(path, Arc::new(decoder), StepNames::plain());
        put(0, "prompt");
        assert!(journal.unanswered_calls(0).unwrap().is_empty());
        put(1, "call");
        let call = "ad4082a6-309e-4a4c-b214-9fe8b2b1c34d";
        assert_eq!(journal.unanswered_calls(0).unwrap(), [call]);
        // The result of another call answers nothing.
        put(2, "success");
        assert_eq!(journal.unanswered_calls(0).unwrap(), [call]);
        put(3, "denied");
        assert!(journal.unanswered_calls(0).unwrap().is_empty());
        assert!(journal.unanswered_calls(3).unwrap().is_empty());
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
        let journal = Journal::new(
            path,
            Arc::new(descriptor::synthetic_decoder()),
            StepNames::plain(),
        );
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
            crate::neutral::reply_text::Cleaning::AsWritten,
            &changed,
            &seal,
        )
        .unwrap()
        .is_none());
    }

    /// The chat's closed messages are the steps of its first stay, and this conversation has
    /// steps with the same numbers.
    #[test]
    fn antigravity_journal_after_a_border_answers_only_for_its_own_steps() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("synthetic.db");
        let db = Connection::open(&path).unwrap();
        db.execute_batch("CREATE TABLE steps(idx INTEGER PRIMARY KEY, step_payload BLOB NOT NULL)")
            .unwrap();
        for idx in 0..3 {
            db.execute("INSERT INTO steps VALUES (?1, ?2)", (idx, prompt(b"again")))
                .unwrap();
        }
        let journal = Journal::new(
            path,
            Arc::new(descriptor::synthetic_decoder()),
            StepNames::after_border("a0d2ad85-1f3b-4c5d-8e9f-001122334455".parse().unwrap()),
        );
        let named = |rows: Vec<Arc<Value>>| -> Vec<String> {
            let ids = rows
                .iter()
                .map(|row| row["id"].as_str().unwrap().to_owned());
            ids.collect()
        };
        let all = journal.transcript_after(None).unwrap().unwrap();
        assert_eq!(
            named(all),
            ["step-a0d2ad85-0", "step-a0d2ad85-1", "step-a0d2ad85-2"]
        );
        let held = journal.messages(&["step-1", "step-a0d2ad85-2"]).unwrap();
        assert_eq!(held.len(), 1);
        assert_eq!(held["step-a0d2ad85-2"]["id"], "step-a0d2ad85-2");
        let rest = journal.transcript_after(Some("step-a0d2ad85-1")).unwrap();
        assert_eq!(named(rest.unwrap()), ["step-a0d2ad85-2"]);
        assert!(journal.transcript_after(Some("step-1")).unwrap().is_none());
    }
}
