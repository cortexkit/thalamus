//! Message content stays in the harness's own store. For a message its host wrote, the
//! runner keeps an index row (identity, numbering, digests, size) and reads the body
//! back from the harness when a read needs it, checking it against the digest taken
//! when the message first arrived. A body whose served form no longer has that digest is
//! refused by name, never served under the same message id.
//!
//! Each harness has one reader here, chosen by the session's recorded locator. Each
//! serializer profile has a closed strip list: members the harness adds to a stored
//! message after the fact that the model never sees, left out of the served form so
//! the harness's own bookkeeping can't change a message's served bytes.
use super::super::promote::{PromotionEvidence, SteerReply};
use crate::neutral::antigravity::StepNames;
use crate::neutral::reply_text::{self, Cleaning, Replies};
use serde::{Deserialize, Serialize};
#[cfg(any(test, feature = "test-seams"))]
use serde_json::json;
use serde_json::Value;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

#[cfg(any(test, feature = "test-seams"))]
static BLOCKED_HISTORY: std::sync::LazyLock<Mutex<HashMap<String, usize>>> =
    std::sync::LazyLock::new(|| Mutex::new(HashMap::new()));

#[cfg(any(test, feature = "test-seams"))]
tokio::task_local! { static CATCHING_UP: (); }

/// Run `read`, which reads a journal on a task of its own because its host attached or changed
/// its state. No admission waits for it, so a [`HistoryReadGuard`] refuses it without counting
/// it, and the next read makes up for it.
#[cfg(any(test, feature = "test-seams"))]
pub async fn catching_up<F: std::future::Future>(read: F) -> F::Output {
    CATCHING_UP.scope((), read).await
}

/// A test can forbid module-side host history reads for one native session.
#[cfg(any(test, feature = "test-seams"))]
pub struct HistoryReadGuard(String);

#[cfg(any(test, feature = "test-seams"))]
impl HistoryReadGuard {
    pub fn arm(native: &str) -> Self {
        assert!(BLOCKED_HISTORY
            .lock()
            .unwrap()
            .insert(native.into(), 0)
            .is_none());
        Self(native.into())
    }
}

#[cfg(any(test, feature = "test-seams"))]
impl Drop for HistoryReadGuard {
    fn drop(&mut self) {
        let attempted = BLOCKED_HISTORY.lock().unwrap().remove(&self.0).unwrap();
        if !std::thread::panicking() {
            assert_eq!(
                attempted, 0,
                "host history reads during admission: {}",
                self.0
            );
        }
    }
}

#[cfg(any(test, feature = "test-seams"))]
pub fn check_history_read(native: &str) -> Result<(), String> {
    if let Some(attempted) = BLOCKED_HISTORY.lock().unwrap().get_mut(native) {
        if CATCHING_UP.try_with(|()| ()).is_err() {
            *attempted += 1;
        }
        return Err(format!("test forbids a host history read for {native}"));
    }
    Ok(())
}

/// Where one session's messages live in its harness's store.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "harness", rename_all = "snake_case", deny_unknown_fields)]
pub enum ContentLocator {
    /// An OpenCode 1 database file and the native session id inside it. No host writes
    /// it any more; it stays so a session record an older build stored still decodes.
    Opencode { database: PathBuf, session: String },
    /// A Pi session's JSONL journal and the session id its header names.
    Pi { file: PathBuf, session: String },
    /// A session on the module's shared OpenCode 2 server, read through its HTTP API.
    /// `server` is that server's state folder, which names it across restarts.
    Opencode2 { session: String, server: String },
    /// A chat in a person's own OpenCode 2, read from that app's database file. Another
    /// program owns the file, so it's only ever opened to read. `blobs` is the folder with the
    /// chat's pictures and large results.
    PersonOpencode2 {
        database: PathBuf,
        blobs: PathBuf,
        session: String,
    },
    /// A Claude Code session file, read through the request journal Claude Code writes
    /// into it, and the session id it belongs to.
    ClaudeCode { file: PathBuf, session: String },
    /// An agent-owned step database and the exact installed decoder source it needs.
    Antigravity {
        file: PathBuf,
        session: String,
        executable: PathBuf,
        version: String,
        sha256: String,
    },
}

impl ContentLocator {
    pub(crate) fn harness(&self) -> &'static str {
        match self {
            Self::Opencode { .. } => "opencode",
            Self::Pi { .. } => "pi",
            Self::Opencode2 { .. } | Self::PersonOpencode2 { .. } => crate::runner::host::OPENCODE2,
            Self::ClaudeCode { .. } => crate::runner::host::CLAUDE_CODE,
            Self::Antigravity { .. } => crate::runner::host::ANTIGRAVITY,
        }
    }

    /// Which of its host's servers holds the session, for a host that runs more than
    /// one. `None` for a host with a single server.
    pub fn server(&self) -> Option<&str> {
        match self {
            Self::Opencode2 { server, .. } => Some(server),
            _ => None,
        }
    }
}

impl crate::runner::Runner {
    pub fn recorded_content_locator(
        &self,
        reference: &str,
    ) -> Result<Option<ContentLocator>, crate::Error> {
        self.store.snapshot(reference, |tx| tx.content_locator())
    }

    /// Every id that a recorded Antigravity chat, or a move of any chat that is under way,
    /// names anywhere in its records. A folder of the Antigravity host with such an id as
    /// its name may be in use: by the chat's launch, by its conversation, or by a
    /// conversation a move is placing. Reading the records as text also finds an id in a
    /// place that a later build adds.
    pub fn ids_antigravity_uses(
        &self,
    ) -> Result<std::collections::HashSet<uuid::Uuid>, crate::Error> {
        Ok(self.store.db.with_read(|conn| {
            let mut ids = std::collections::HashSet::new();
            for query in [
                "SELECT record FROM harness_runner_session WHERE json_extract(record,'$.harness')='antigravity'",
                "SELECT locator FROM harness_runner_content_source WHERE harness='antigravity'",
                "SELECT request FROM runner_move_reply",
                "SELECT reply FROM runner_move_reply",
                "SELECT metadata FROM runner_move_receive",
            ] {
                let mut rows = conn.prepare(query)?;
                let mut rows = rows.query([])?;
                while let Some(row) = rows.next()? {
                    let text = row.get_ref(0)?.as_str()?;
                    ids.extend(
                        text.as_bytes()
                            .windows(36)
                            .filter(|id| id[8] == b'-' && id[13] == b'-' && id[18] == b'-')
                            .filter_map(|id| uuid::Uuid::try_parse_ascii(id).ok()),
                    );
                }
            }
            Ok(ids)
        })?)
    }

    /// Every executable a recorded Antigravity chat needs to be read, as its SHA-256, its
    /// path and its version.
    pub fn recorded_step_executables(
        &self,
    ) -> Result<BTreeSet<(String, PathBuf, String)>, crate::Error> {
        let locators = self.store.db.with_read(|conn| {
            let mut query =
                conn.prepare("SELECT locator FROM harness_runner_content_source WHERE harness=?1")?;
            let rows = query.query_map([crate::runner::host::ANTIGRAVITY], |row| {
                row.get::<_, String>(0)
            })?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
        })?;
        // A record this build can't read names no executable it could use.
        Ok(locators
            .iter()
            .filter_map(|locator| match serde_json::from_str(locator) {
                Ok(ContentLocator::Antigravity {
                    executable,
                    version,
                    sha256,
                    ..
                }) => Some((sha256, executable, version)),
                _ => None,
            })
            .collect())
    }
}

/// Reads one session's messages from its harness's store.
pub trait HarnessContent: Send + Sync + 'static {
    /// Whether the harness's store holds messages a restart left behind (the session
    /// record's `excluded_message_ids`) that this reader has to leave out itself.
    fn leaves_out(&self) -> bool {
        false
    }
    /// What to leave out from now on, given before each use of a reader that asks for it.
    fn leave_out(&self, _excluded: BTreeSet<String>) {}
    /// Drop the rows kept from reads of the session's window when none was read for
    /// `unused_for`.
    fn let_go(&self, _unused_for: std::time::Duration) {}
    /// Whether a body miss would contact the running host rather than read a local
    /// immutable/cache or read-only file source.
    fn requires_live_host(&self) -> bool {
        false
    }
    /// Each named message as the harness stores it, before the strip list, keyed by
    /// message id. A message the store doesn't hold is absent from the answer. It blocks
    /// the calling thread until the harness answers; a caller that can wait without
    /// holding its thread uses [`Self::messages_later`].
    fn messages(&self, mids: &[&str]) -> Result<HashMap<String, Value>, String>;

    /// Local-only recovery hydration. A reader that needs a host must explicitly
    /// implement an offline source; its ordinary HTTP/RPC path is never a fallback.
    fn recovery_messages(&self, mids: &[&str]) -> Result<HashMap<String, Value>, String> {
        if self.requires_live_host() {
            Err("the host is recovering and the body is not cached".into())
        } else {
            self.messages(mids)
        }
    }
    /// Facts that bare message bodies omit, read from the harness's own rows.
    fn entry_facts(
        &self,
        _mids: &[&str],
    ) -> Result<HashMap<String, crate::bridge::shim_v4::StepFacts>, String> {
        Ok(HashMap::new())
    }
    /// The result the harness stored for each of `calls` (tool call ids of message `mid`)
    /// apart from that message, keyed by call id: for Claude Code, the `tool_result` block
    /// of the user row it wrote for the call. A call with no stored result is absent, and
    /// so is every call of a harness that keeps a call's result on the message making it.
    fn call_results(&self, _mid: &str, _calls: &[&str]) -> Result<HashMap<String, Value>, String> {
        Ok(HashMap::new())
    }
    /// The parts of each named user message the harness wrote rather than the person
    /// (llm-runner `host_parts`), by message id: each part's stored key, in stored order,
    /// with the contract's host code when the part has one. Only parts the harness's own
    /// records identify exactly are named. A message with none, and one the store doesn't
    /// hold, is absent. Every harness but Claude Code names none.
    fn host_parts(
        &self,
        _mids: &[&str],
    ) -> Result<HashMap<String, Vec<cortexkit_role_llm_runner::read::HostPart>>, String> {
        Ok(HashMap::new())
    }
    /// The model's thinking the harness stored with the reply whose body is `message`, read
    /// apart from that body, which doesn't carry it (`runner::thinking`). `None` when there is
    /// none, or when the stored reply is no longer the one `message` was read from. Only
    /// Antigravity's store has any to give; other harnesses' bodies hold their thinking.
    fn thinking(&self, _message: &Value) -> Result<Option<String>, String> {
        Ok(None)
    }
    /// The pictures of step `message`, a body that this reader gave, as its host reports them
    /// when the runner takes the step in. For a step that the runner hasn't taken in yet, so
    /// that a compaction provider reads it as it will stay. Only Antigravity's steps have any.
    fn step_pictures(
        &self,
        _message: &Value,
    ) -> Result<Option<crate::runner::step_pictures::StepPictures>, String> {
        Ok(None)
    }
    /// The bytes of the picture at `place` among those of step `mid`. `None` when the store
    /// has them no longer.
    fn step_picture(&self, _mid: &str, _place: usize) -> Result<Option<Vec<u8>>, String> {
        Ok(None)
    }
    /// [`Self::messages`], awaited instead of blocking the calling thread. A harness read
    /// over HTTP (OpenCode 2's) runs on its own runtime and is awaited here. By default
    /// the whole batch is read in one job on a blocking thread: a local journal can have
    /// megabytes to read and parse, or be locked by another read, and an async worker held
    /// up by that serves no other session.
    fn messages_later(
        self: Arc<Self>,
        mids: Vec<String>,
    ) -> futures_util::future::BoxFuture<'static, Result<HashMap<String, Value>, String>> {
        #[cfg(any(test, feature = "test-seams"))]
        let catching_up = CATCHING_UP.try_with(|()| ()).is_ok();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                let mids: Vec<&str> = mids.iter().map(String::as_str).collect();
                // The blocking thread doesn't inherit the caller's task-local mark.
                #[cfg(any(test, feature = "test-seams"))]
                if catching_up {
                    return CATCHING_UP.sync_scope((), || self.messages(&mids));
                }
                self.messages(&mids)
            })
            .await
            .map_err(|_| "harness store unreadable: the read stopped".to_owned())?
        })
    }
    /// Read the indexed messages of a host run, oldest first, starting just after
    /// `previous` (`None` at the host session's start). The host lists every row, but
    /// the index holds only the rows making up the model's transcript, so pages may
    /// contain other rows to skip. File readers need no pagination; HTTP readers can
    /// use the known position without listing the session from its start.
    /// `full_pages` uses the full bounded page for sparse tool selections, where
    /// user and non-tool messages can sit between the requested ids.
    fn messages_run_later(
        self: Arc<Self>,
        mids: Vec<String>,
        _previous: Option<String>,
        _full_pages: bool,
    ) -> futures_util::future::BoxFuture<'static, Result<HashMap<String, Value>, String>> {
        self.messages_later(mids)
    }
    /// The serializer profile whose strip list gives a message's served form.
    fn profile(&self) -> &'static str;
    /// Every entry on the session's active path, oldest first, messages in their served
    /// form and the harness's own control entries (a compaction it wrote) as stored: what
    /// a host that doesn't list its own transcript is read from.
    fn transcript(&self) -> Result<Vec<Value>, String> {
        Err("this harness's store doesn't list a session's transcript".into())
    }
    /// Full transcript rows (including message position metadata), by indexed id.
    fn transcript_rows(
        &self,
        _mids: &[&str],
        _max_bytes: usize,
    ) -> Result<HashMap<String, Value>, String> {
        Err("this harness's store cannot read transcript rows by id".into())
    }
    #[cfg(any(test, feature = "test-seams"))]
    fn journal_read_bytes(&self) -> (u64, u64) {
        (0, 0)
    }
    /// The entries after entry `after` on the session's active path (all of them when
    /// `after` is `None`), as [`Self::transcript`] gives them; `None` when `after` isn't on
    /// the path any more.
    fn transcript_after(&self, after: Option<&str>) -> Result<Option<Vec<Row>>, String> {
        Ok(rows_after(&self.transcript()?, after)
            .map(|rows| rows.into_iter().map(Arc::new).collect()))
    }
}

/// Open stored content even if the module did not configure or attach its live host.
#[async_trait::async_trait]
pub trait ContentAdapters: Send + Sync {
    fn opencode2_reader(
        &self,
        session: &str,
        server: &str,
        pages: Arc<NumberFillPages>,
    ) -> Arc<dyn HarnessContent>;
    fn claude_code_journal(&self, file: &std::path::Path, rules: u32) -> Arc<dyn HarnessContent>;
    fn gemini_step_journal(
        &self,
        _file: &std::path::Path,
        _executable: &std::path::Path,
        _version: &str,
        _sha256: &str,
        _names: StepNames,
    ) -> Result<Arc<dyn HarnessContent>, String> {
        Err("Gemini step journal is not installed".into())
    }
    fn read_endpoint_unpublished(&self, locator: &ContentLocator) -> bool;
    async fn scan_media(
        &self,
        session: String,
        server: String,
        after: Option<i64>,
    ) -> Result<super::media_backfill::Page, String>;
    async fn promotion_evidence(
        &self,
        content: Option<&ContentLocator>,
        mid: &str,
        trigger: &str,
    ) -> PromotionEvidence;
    async fn promoted_steer_reply(
        &self,
        content: Option<&ContentLocator>,
        mid: &str,
    ) -> Option<SteerReply>;
    /// A reader of Pi session `session`'s journal `file`, which reads it without changing
    /// it.
    fn pi_journal_file(&self, file: &std::path::Path, session: &str) -> Box<dyn PiJournalFile>;
}

/// One Pi session journal, read without changing it, as the module's Pi reader opens it
/// ([`ContentAdapters::pi_journal_file`]).
pub trait PiJournalFile: Send {
    /// The entries with ids `ids`, each with the active path's last edit of it.
    fn entries(&mut self, ids: &[&str]) -> Result<HashMap<String, PiFound>, String>;

    /// The entries on the active path after `after` (all of them when `None`), each as
    /// `serve` serves it with its heap size; `None` when `after` isn't on the active path.
    /// Rows served by the read before are handed back as the same shared rows.
    fn served_after(
        &mut self,
        after: Option<&str>,
        serve: &PiServe,
    ) -> Result<Option<Vec<Row>>, PiReadError>;

    /// The heap the rows kept from the last read take.
    fn served_heap(&self) -> usize;

    /// Drop the rows kept from the last read.
    fn forget_served(&mut self);
}

/// How [`PiJournalFile::served_after`] serves one entry, given the active path's last edit of
/// it: the served row and its heap size, or why the entry can't be served.
pub type PiServe = dyn Fn(Value, Option<&Value>) -> Result<(Value, usize), String>;

/// A Pi journal entry with the active path's last `context_edit` of it, if any.
pub struct PiFound {
    pub entry: Value,
    pub last_edit: Option<Value>,
}

/// Why a Pi journal read failed.
pub enum PiReadError {
    /// `serve` refused an entry, for this reason.
    Served(String),
    /// The journal couldn't be read, for this reason.
    Unreadable(String),
}

/// One stored message or entry of a session's transcript as a host or harness store
/// serves it, shared between whoever keeps it and the reads that take it: a read of a
/// kept window then costs a reference count per row rather than a copy of it, and a
/// reader that kept the same row from an earlier read can tell it is unchanged without
/// comparing it whole.
pub type Row = Arc<Value>;

/// The most memory every session's kept window rows take together, per host that keeps
/// them (the OpenCode 2 host's kept transcripts, and the Pi journal readers' served
/// rows), on a computer with enough memory ([`kept_windows_limit`]), as [`heap_size`]
/// estimates it. A message takes about 2.4 times its JSON's size
/// once parsed (each small object of a tool call costs more than its text), so this holds
/// 100 sessions each with 4 MiB of window JSON. Past it, the window read longest ago is
/// dropped. That costs memory and time, never correctness: its session reads the window
/// from the host again at its next read, as after a module restart.
pub const KEPT_WINDOWS_HEAP_BYTES: usize = 1 << 30;

/// The most memory one host's kept window rows take on this computer:
/// [`KEPT_WINDOWS_HEAP_BYTES`], or a twentieth of the installed memory when that is less.
pub fn kept_windows_limit() -> usize {
    thalamus_harness::memory::at_most_a_twentieth(KEPT_WINDOWS_HEAP_BYTES)
}

/// What an allocation of `bytes` takes: a header, rounded up to 16 bytes.
fn allocation(bytes: usize) -> usize {
    if bytes == 0 {
        0
    } else {
        (bytes + 8).next_multiple_of(16).max(32)
    }
}

/// About how much memory `value` takes once parsed, beyond the `Value` itself, which its
/// parent holds: each string's and array's allocation as the allocator rounds it, and
/// each object's B-tree nodes (serde_json keeps an object as a `BTreeMap`, each of whose
/// nodes has room for eleven entries however few it holds). A parsed message takes about
/// 2.4 times its JSON's size, mostly in those nodes.
pub(crate) fn heap_size(value: &Value) -> usize {
    const VALUE: usize = std::mem::size_of::<Value>();
    // A B-tree node: its parent link, two lengths, and eleven keys and values.
    const NODE: usize = 16 + 11 * (std::mem::size_of::<String>() + VALUE);
    match value {
        Value::Null | Value::Bool(_) | Value::Number(_) => 0,
        Value::String(text) => allocation(text.len()),
        Value::Array(items) => {
            allocation(items.len() * VALUE) + items.iter().map(heap_size).sum::<usize>()
        }
        Value::Object(fields) => {
            // A tree of more than one node fills each about two thirds, with a node above.
            let nodes = match fields.len() {
                0 => 0,
                1..=11 => 1,
                many => many.div_ceil(8) + 1,
            };
            nodes * allocation(NODE)
                + fields
                    .iter()
                    .map(|(key, value)| allocation(key.len()) + heap_size(value))
                    .sum::<usize>()
        }
    }
}

/// About how much memory keeping `row` as a [`Row`] in a list takes: the list's pointer,
/// the shared allocation holding the `Value` and its two counts, and the row's own
/// [`heap_size`].
pub fn kept_row_heap(row: &Value) -> usize {
    std::mem::size_of::<Row>()
        + allocation(2 * std::mem::size_of::<usize>() + std::mem::size_of::<Value>())
        + heap_size(row)
}

/// `rows` after the one whose `id` is `after` (all of them when `after` is `None`);
/// `None` when no row has that id.
pub fn rows_after<R: Clone + std::borrow::Borrow<Value>>(
    rows: &[R],
    after: Option<&str>,
) -> Option<Vec<R>> {
    let start = match after {
        None => 0,
        Some(after) => {
            rows.iter()
                .position(|row| row.borrow()["id"].as_str() == Some(after))?
                + 1
        }
    };
    Some(rows[start..].to_vec())
}

/// A message's served form: the stored message under `profile`'s strip list (the
/// contract's `served_bytes::served_body`), without the members the harness adds after
/// the fact for its own bookkeeping, and with each text part of a model reply cleaned by
/// `cleaning` of the tag notation the model echoed (`clean_reply`, the rule
/// the compaction view library maps replies with). The harness stores a reply exactly
/// as the model wrote it, `§32§ ` prefix included, and keeps it; every read serves it
/// cleaned. A person's text, a tool's output and every other message are served as
/// stored. A profile the contract doesn't name is refused, so a session is never
/// rebuilt by the wrong rule.
pub fn served_message(profile: &str, cleaning: Cleaning, message: &Value) -> Result<Value, String> {
    let mut served = if profile == crate::compaction::GEMINI_SERIALIZER_PROFILE {
        // The native reader already omits provider bookkeeping. Its raw step seal
        // stays in the body so even a change outside the visible parts is detected.
        message.clone()
    } else {
        cortexkit_role_llm_runner::served_bytes::served_body(profile, message, true)
            .map_err(|error| error.to_string())?
    };
    if profile == crate::compaction::PI_SERIALIZER_PROFILE {
        omit_pi_tool_display(&mut served);
    }
    if cleaning != Cleaning::AsWritten {
        clean_reply_text(profile, &mut served, |text| cleaning.clean(text));
    }
    Ok(served)
}

/// A tool row's UI data is not part of a stored or served Pi entry.
pub fn omit_pi_tool_display(entry: &mut Value) {
    const DISPLAY: &str = "cortexkit/harness-display";
    if entry["type"] != "message" || entry["message"]["role"] != "toolResult" {
        return;
    }
    let message = entry["message"]
        .as_object_mut()
        .expect("tool result message");
    let Some(details) = message.get_mut("details").and_then(Value::as_object_mut) else {
        return;
    };
    if details.remove(DISPLAY).is_some() && details.is_empty() {
        message.remove("details");
    }
}

/// The view library's plan version whose reply cleaning came before the current one's.
/// The two differ only in the space beside a tag removed from the middle of a reply:
/// the earlier rule left it, so a tag between two words cleaned to two spaces, and a
/// tag before a full stop to a space before it. Replies taken in under the earlier
/// rule carry the digest of that form ([`served_with_seal`]).
const EARLIER_CLEANING_PLAN: u32 = 3;

/// Clean each text part of a model reply in place, in `profile`'s message shape.
fn clean_reply_text(profile: &str, message: &mut Value, clean: impl Fn(&str) -> String) {
    let parts = match profile {
        // An OpenCode 2 row: `{"type": "assistant", "content": [{"type": "text", ...}]}`.
        crate::compaction::OPENCODE2_SERIALIZER_PROFILE if message["type"] == "assistant" => {
            message.get_mut("content")
        }
        // A Pi entry: `{"type": "message", "message": {"role": "assistant", "content": [...]}}`.
        crate::compaction::PI_SERIALIZER_PROFILE
            if message["type"] == "message" && message["message"]["role"] == "assistant" =>
        {
            message
                .get_mut("message")
                .and_then(|inner| inner.get_mut("content"))
        }
        // A Messages API message: `{"role": "assistant", "content": [...]}`.
        crate::compaction::ANTHROPIC_SERIALIZER_PROFILE if message["role"] == "assistant" => {
            message.get_mut("content")
        }
        _ => None,
    };
    for part in parts.and_then(Value::as_array_mut).into_iter().flatten() {
        if part["type"] != "text" {
            continue;
        }
        if let Some(text) = part.get("text").and_then(Value::as_str) {
            part["text"] = Value::String(clean(text));
        }
    }
}

/// Whether `served`, a model reply as it is served under the newer rule for section signs, has one
/// that the older rule would take out.
pub(crate) fn has_own_signs(profile: &str, served: &Value) -> bool {
    let found = std::cell::Cell::new(false);
    let look = |text: &str| {
        let now = Cleaning::CopiedNumbers.clean(text);
        if Cleaning::EverySign.clean(&now) != now {
            found.set(true);
        }
        now
    };
    if profile == crate::compaction::GEMINI_SERIALIZER_PROFILE {
        // These bodies are cleaned where they are shown.
        super::entry_codec::gemini_answers(served).for_each(|text| {
            look(text);
        });
    } else {
        clean_reply_text(profile, &mut served.clone(), look);
    }
    found.get()
}

/// A model reply's served form as the earlier cleaning rule gave it
/// ([`EARLIER_CLEANING_PLAN`]). Never served: it exists to recognise a stored digest.
pub(crate) fn served_cleaned_before(profile: &str, message: &Value) -> Result<Value, String> {
    let mut served = served_message(profile, Cleaning::AsWritten, message)?;
    clean_reply_text(profile, &mut served, |text| {
        reply_text::clean_for(EARLIER_CLEANING_PLAN, text)
    });
    Ok(served)
}

/// OpenCode 2.4.5 can clear the top-level retry bookkeeping of a completed reply.
/// An older Thalamus build still verifies new seals once the host has cleared retry;
/// while retry is present on the host's newest assistant, that build checks the full
/// row and may refuse the read.
/// If a 2.4.4 seal covered retry and OpenCode later clears it, verified reads
/// refuse the changed body rather than replacing that older seal.
pub fn omit_opencode2_retry(message: &mut Value) {
    if message["type"] == "assistant" {
        if let Some(members) = message.as_object_mut() {
            members.remove("retry");
        }
    }
}

/// Which served form a message's stored digest was taken over.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Sealed {
    /// The form served now.
    Current,
    /// A form an earlier build served the message in: uncleaned, or cleaned by the
    /// earlier rule. `retexted` says whether the current rule gives another text than
    /// the earlier cleaning rule did, which is the text a reader may have kept.
    Earlier { retexted: bool },
}

/// The served form of `host` (a message as the harness stores it), when it is still
/// the message that was served under `digest`, and which form `digest` names.
///
/// A reply's digest is taken over its served form when it is taken in, so a reply taken
/// in before a change to how replies are served carries the digest of an earlier form:
/// the uncleaned form, from before replies were served cleaned (the stored message
/// without the members its harness adds for its own bookkeeping, tags and all), or the
/// form the earlier cleaning rule gave. It is still the same message when one of those
/// matches.
///
/// Such a reply is served in the current form when that reads the same as what the
/// earlier rule gave. When the two differ ([`Sealed::Earlier`] with `retexted`), it is
/// served as the earlier rule gave it: readers keep a message by the session's history
/// version, so the text may change only together with that version, and that happens in
/// the one write that moves the reply to the current form's digest
/// (`Tx::reseal_replies`). From then on its digest names the current form, and this
/// serves that.
pub(crate) fn served_with_seal(
    profile: &str,
    cleaning: Cleaning,
    host: &Value,
    digest: &str,
) -> Result<Option<(Value, Sealed)>, String> {
    let full = match_seal(profile, cleaning, host, digest)?;
    if full.is_none() {
        if let Some(named) = with_direct_callers(profile, host) {
            // The form is served as it is now: readers never showed the member.
            if match_seal(profile, cleaning, &named, digest)?.is_some() {
                return Ok(Some((
                    served_message(profile, cleaning, host)?,
                    Sealed::Earlier { retexted: false },
                )));
            }
        }
    }
    if full.is_some()
        || profile != crate::compaction::OPENCODE2_SERIALIZER_PROFILE
        || host["type"] != "assistant"
        || host.get("retry").is_none()
    {
        return Ok(full);
    }
    // The seal, not the current server version, says which form the reader was served.
    let mut without_retry = host.clone();
    omit_opencode2_retry(&mut without_retry);
    match_seal(profile, cleaning, &without_retry, digest)
}

/// A Messages API answer with calls as builds up to 0.1.0 served it until the answer was sent
/// back: each call named the model as its caller. `None` for any other message. Never served: it
/// exists to recognise the digest of an answer that was stored in that form.
fn with_direct_callers(profile: &str, host: &Value) -> Option<Value> {
    if profile != crate::compaction::ANTHROPIC_SERIALIZER_PROFILE || host["role"] != "assistant" {
        return None;
    }
    let mut named = host.clone();
    let mut calls = 0;
    for block in named["content"].as_array_mut()? {
        if block["type"] == "tool_use" && block.get("caller").is_none() {
            block["caller"] = serde_json::json!({"type": "direct"});
            calls += 1;
        }
    }
    (calls > 0).then_some(named)
}

fn match_seal(
    profile: &str,
    cleaning: Cleaning,
    host: &Value,
    digest: &str,
) -> Result<Option<(Value, Sealed)>, String> {
    // The digest says which rule the reply was stored by. A session changes its rule at one
    // message, so a reply can have either, and keeps the text that its readers have.
    let by_rule = |rule| -> Result<_, String> {
        let served = served_message(profile, rule, host)?;
        let same = is_digest_of(&served, digest);
        Ok((served, same))
    };
    let (mut served, same) = by_rule(cleaning)?;
    if same {
        return Ok(Some((served, Sealed::Current)));
    }
    let other = match cleaning {
        Cleaning::AsWritten => return Ok(None),
        Cleaning::EverySign => Cleaning::CopiedNumbers,
        Cleaning::CopiedNumbers => Cleaning::EverySign,
    };
    let (by_other, same) = by_rule(other)?;
    if same {
        return Ok(Some((by_other, Sealed::Current)));
    }
    if other == Cleaning::EverySign {
        // The forms before this rule are all older than a session's own section signs.
        served = by_other;
    }
    let before = served_cleaned_before(profile, host)?;
    if is_digest_of(&before, digest) || by_rule(Cleaning::AsWritten)?.1 {
        let retexted = before != served;
        let shown = if retexted { before } else { served };
        return Ok(Some((shown, Sealed::Earlier { retexted })));
    }
    Ok(None)
}

/// [`served_with_seal`] for a caller that only needs the message.
pub fn served_if_unchanged(
    profile: &str,
    cleaning: Cleaning,
    host: &Value,
    digest: &str,
) -> Result<Option<Value>, String> {
    Ok(served_with_seal(profile, cleaning, host, digest)?.map(|(served, _)| served))
}

/// The digest an entry is stored under: the contract's content digest of its served
/// form, the one its codec takes at intake (`DecodedEntry::content_digest`).
pub fn entry_digest(served: &Value) -> String {
    cortexkit_role_llm_runner::content_digest::content_digest(served)
}

/// Whether `digest`, an entry's stored digest, is the digest of `served`. Earlier builds
/// stored some rows (a message served without stripped members, a reply moved to its
/// cleaned form's digest) under the SHA-256 of the runner's own JSON printing ([`super::transcript::digest`]) instead
/// of [`entry_digest`]. The two agree except on numbers the printings write differently:
/// the content digest writes 6.8e-6 as `0.0000068`, as JavaScript does. Checking one rule
/// against a row stored under the other refused or kept such a message for good, so a
/// row stored under either is recognised.
pub(crate) fn is_digest_of(served: &Value, digest: &str) -> bool {
    entry_digest(served) == digest || super::transcript::digest(served) == digest
}

/// Whether `message` carries a member `profile`'s strip list leaves out.
pub(crate) fn carries_stripped(profile: &str, message: &Value) -> Result<bool, String> {
    Ok(served_message(profile, Cleaning::AsWritten, message)? != *message)
}

/// Replies that reads found on the digest of an earlier served form whose text the
/// current cleaning rule gives differently ([`Sealed::Earlier`] with `retexted`), per
/// session, until the session's sweep moves each to the current form and raises the
/// session's history version (`Runner::reseal_found`). Until then every read serves the
/// earlier text.
///
/// Kept in memory only: a note lost at a restart is made again by the next read of the
/// reply.
#[derive(Default)]
pub(crate) struct EarlierSeals(Mutex<HashMap<String, BTreeSet<String>>>);

/// Replies noted per session before further finds wait for the sweep to take these: a
/// sweep moves a batch of this size, and a reply not noted now is noted when read again.
pub(crate) const EARLIER_SEALS_NOTED: usize = 64;

impl EarlierSeals {
    /// Note that `mid` of `session_ref` is still served in its earlier text.
    pub(crate) fn note(&self, session_ref: &str, mid: &str) {
        let mut noted = self.0.lock().unwrap_or_else(|p| p.into_inner());
        let mids = noted.entry(session_ref.to_owned()).or_default();
        if mids.len() < EARLIER_SEALS_NOTED {
            mids.insert(mid.to_owned());
        }
    }

    /// Take every reply noted for `session_ref`.
    pub(crate) fn take(&self, session_ref: &str) -> Vec<String> {
        self.0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(session_ref)
            .map(|mids| mids.into_iter().collect())
            .unwrap_or_default()
    }

    /// Whether any reply is noted for `session_ref`.
    pub(crate) fn any(&self, session_ref: &str) -> bool {
        self.0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains_key(session_ref)
    }
}

/// Open readers, one per session, so a read doesn't reopen the harness's database.
pub struct ContentSources {
    pub(crate) adapters: &'static dyn ContentAdapters,
    open: Mutex<HashMap<String, Arc<dyn HarnessContent>>>,
    pub number_fill_pages: Arc<NumberFillPages>,
    /// Replies whose stored digest names an earlier served form ([`EarlierSeals`]).
    pub(crate) earlier: Arc<EarlierSeals>,
    /// How each session's model replies are served
    /// ([`crate::runner::SessionRecord::replies`]).
    replies: Mutex<HashMap<String, Replies>>,
    /// Bodies read lately that reads ask for again and again ([`BodyCache`]).
    pub(crate) bodies: Arc<BodyCache>,
    /// The part of a running turn's summary each session's last rewrite folded.
    pub(super) folds: super::run_folds::FoldMemos,
}

impl ContentSources {
    pub fn new(adapters: &'static dyn ContentAdapters) -> Self {
        Self {
            adapters,
            open: Default::default(),
            number_fill_pages: Default::default(),
            earlier: Default::default(),
            replies: Default::default(),
            bodies: Default::default(),
            folds: Default::default(),
        }
    }

    /// `session_ref`'s reader, when one is already open.
    pub(crate) fn open_reader(&self, session_ref: &str) -> Option<Arc<dyn HarnessContent>> {
        self.open
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(session_ref)
            .cloned()
    }

    /// The reader for `session_ref`, opened from `locator` the first time, for a session
    /// recorded with host-text rules `host_text_rules` (0 when it was recorded with none;
    /// `runner::host::Launch::host_text_rules`). `after_border` says whether the chat moved
    /// here without its closed messages, which decides how Antigravity's steps are named.
    pub fn reader(
        &self,
        session_ref: &str,
        locator: &ContentLocator,
        host_text_rules: u32,
        after_border: bool,
    ) -> Result<Arc<dyn HarnessContent>, String> {
        let mut open = self.open.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(reader) = open.get(session_ref) {
            return Ok(reader.clone());
        }
        let reader: Arc<dyn HarnessContent> = match locator {
            // OpenCode 1's database: no host writes this locator any more, and a record
            // that still names one has no harness left to read it from.
            ContentLocator::Opencode { .. } => {
                return Err("harness store unreadable: OpenCode 1 is no longer served".into())
            }
            ContentLocator::Pi { file, session } => pi_journal(self.adapters, file, session),
            ContentLocator::Opencode2 { session, server } => {
                self.adapters
                    .opencode2_reader(session, server, self.number_fill_pages.clone())
            }
            ContentLocator::PersonOpencode2 {
                database,
                blobs,
                session,
            } => Arc::new(
                crate::runner::person_store::OpenCodeStore::open_with_blob_directory(
                    database, blobs,
                )
                .map_err(|error| error.to_string())?
                .chat(session),
            ),
            ContentLocator::ClaudeCode { file, .. } => {
                self.adapters.claude_code_journal(file, host_text_rules)
            }
            ContentLocator::Antigravity {
                file,
                session,
                executable,
                version,
                sha256,
            } => {
                let names = if after_border {
                    let conversation = session.parse().map_err(|error| {
                        format!("the Antigravity conversation {session} has no usable id: {error}")
                    })?;
                    StepNames::after_border(conversation)
                } else {
                    StepNames::plain()
                };
                self.adapters
                    .gemini_step_journal(file, executable, version, sha256, names)?
            }
        };
        open.insert(session_ref.to_owned(), reader.clone());
        Ok(reader)
    }

    /// Forget `session_ref`'s reader, after its locator changed or the session ended.
    pub fn forget(&self, session_ref: &str) {
        self.open
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(session_ref);
        self.forget_replies(session_ref);
        self.bodies.forget(session_ref);
        self.folds.forget(session_ref);
        self.earlier.take(session_ref);
    }

    /// How `session_ref` serves its replies, once known.
    pub(crate) fn replies(&self, session_ref: &str) -> Option<Replies> {
        self.replies
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(session_ref)
            .copied()
    }

    pub(crate) fn remember_replies(&self, session_ref: &str, replies: Replies) {
        self.replies
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(session_ref.to_owned(), replies);
    }

    /// Forget how `session_ref` serves its replies, after its record changed it: an applied
    /// plan change gave it a compaction item, so its requests show numbers from then on.
    pub(crate) fn forget_replies(&self, session_ref: &str) {
        self.replies
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(session_ref);
    }

    /// Read `session_ref`'s messages from `reader`, a stand-in for its harness.
    #[cfg(any(test, feature = "test-seams"))]
    pub(crate) fn install(&self, session_ref: &str, reader: Arc<dyn HarnessContent>) {
        self.open
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(session_ref.to_owned(), reader);
    }
}

/// How many bodies [`BodyCache`] keeps, across every session.
const CACHED_BODIES: usize = 32;
/// The largest body [`BodyCache`] keeps; a larger one (a reply carrying media, say) is
/// read from the harness each time.
const CACHED_BODY_BYTES: usize = 256 * 1024;

/// One cached body's key: the session, the message, the digest the read that served the
/// body checked it against, and how that read served replies.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct BodyKey {
    pub session_ref: String,
    pub mid: String,
    pub digest: String,
    pub cleaning: Cleaning,
}

/// Served bodies of messages that reads ask for again and again: a session's newest
/// reply, which every observation pass and every model step of a turn may need, and
/// which on OpenCode 2 is an HTTP request to the shared server each time. A body is kept
/// under the digest its read checked it against, so the cache only ever serves the bytes
/// a read already served under that message id. The least recently used body goes first.
#[derive(Default)]
pub(crate) struct BodyCache {
    bodies: Mutex<std::collections::VecDeque<(BodyKey, String)>>,
}

impl BodyCache {
    /// The body cached under `key`, now the most recently used.
    pub(crate) fn get(&self, key: &BodyKey) -> Option<String> {
        let mut bodies = self.bodies.lock().unwrap_or_else(|p| p.into_inner());
        let at = bodies.iter().position(|(cached, _)| cached == key)?;
        let found = bodies.remove(at)?;
        let body = found.1.clone();
        bodies.push_back(found);
        Some(body)
    }

    /// Keep `body` under `key`, dropping the least recently used body past the limit.
    pub(crate) fn put(&self, key: BodyKey, body: &str) {
        if body.len() > CACHED_BODY_BYTES {
            return;
        }
        let mut bodies = self.bodies.lock().unwrap_or_else(|p| p.into_inner());
        bodies.retain(|(cached, _)| *cached != key);
        bodies.push_back((key, body.to_owned()));
        while bodies.len() > CACHED_BODIES {
            bodies.pop_front();
        }
    }

    fn forget(&self, session_ref: &str) {
        self.bodies
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .retain(|(cached, _)| cached.session_ref != session_ref);
    }
}

/// Pi: entries in the session's JSONL journal, on its active path. A read serves an
/// entry with the active path's last `context_edit` of it applied, if one exists: the
/// edit's replacement content stands in for the entry's own, and a null replacement
/// removes it. That is the body every runner serves for a Pi entry (llm-runner's
/// `serializer_profile::pi_served_body`).
///
/// The rows a read of the session's window serves are kept by the journal reader and
/// shared with the read ([`PiJournalFile::served_after`]), so
/// the next read serves only entries new since and hands the rest back as they are. Every
/// reader's kept rows together stay within [`kept_windows_limit`] ([`PiKept`]).
pub struct PiJournal {
    pub journal: Mutex<Box<dyn PiJournalFile>>,
    #[cfg(any(test, feature = "test-seams"))]
    native: String,
    /// This reader's place in [`PI_KEPT`].
    id: u64,
}

/// A reader of Pi session `session`'s journal `file`, opened through `adapters`: the same
/// reader the runner opens for a Pi session it hosts, so a copy read offline gives the same
/// entries.
pub fn pi_journal(
    adapters: &dyn ContentAdapters,
    file: &std::path::Path,
    session: &str,
) -> Arc<dyn HarnessContent> {
    pi_reader(adapters, file, session)
}

/// [`pi_journal`], as its own type.
pub fn pi_reader(
    adapters: &dyn ContentAdapters,
    file: &std::path::Path,
    session: &str,
) -> Arc<PiJournal> {
    Arc::new_cyclic(|reader: &std::sync::Weak<PiJournal>| PiJournal {
        journal: Mutex::new(adapters.pi_journal_file(file, session)),
        #[cfg(any(test, feature = "test-seams"))]
        native: session.to_owned(),
        id: PI_KEPT
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .register(reader.clone()),
    })
}

impl Drop for PiJournal {
    fn drop(&mut self) {
        PI_KEPT
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(self.id);
    }
}

/// How much memory each Pi journal reader's kept rows take, and when each last read its
/// window. When they take more than [`kept_windows_limit`] together, the rows of the
/// readers that read longest ago are dropped; such a reader serves its whole window again
/// at its next read.
#[derive(Default)]
struct PiKept {
    readers: HashMap<u64, KeptReader>,
    heap: usize,
    next_id: u64,
    reads: u64,
}

struct KeptReader {
    reader: std::sync::Weak<PiJournal>,
    heap: usize,
    /// When it last read, by [`PiKept::reads`] and by the clock.
    read: u64,
    used: tokio::time::Instant,
}

static PI_KEPT: std::sync::LazyLock<Mutex<PiKept>> = std::sync::LazyLock::new(Default::default);

impl PiKept {
    fn register(&mut self, reader: std::sync::Weak<PiJournal>) -> u64 {
        self.next_id += 1;
        self.readers.insert(
            self.next_id,
            KeptReader {
                reader,
                heap: 0,
                read: 0,
                used: tokio::time::Instant::now(),
            },
        );
        self.next_id
    }

    fn remove(&mut self, id: u64) {
        if let Some(gone) = self.readers.remove(&id) {
            self.heap -= gone.heap;
        }
    }

    /// Whether reader `id` keeps rows it hasn't used for `unused_for`. They count as gone
    /// from now on; the caller drops them.
    fn unused(&mut self, id: u64, unused_for: std::time::Duration) -> bool {
        let unused = |kept: &&mut KeptReader| kept.heap > 0 && kept.used.elapsed() >= unused_for;
        let Some(kept) = self.readers.get_mut(&id).filter(unused) else {
            return false;
        };
        self.heap -= std::mem::take(&mut kept.heap);
        true
    }

    /// Reader `id` just read, and now keeps `heap` bytes of rows. Answers the readers
    /// whose rows are to be dropped to bring every reader's together within `total`: the
    /// readers that read longest ago, and reader `id` itself when its rows alone are over
    /// it. They count as keeping nothing from now on; the caller drops their rows once it
    /// no longer holds this registry, so no reader's lock is ever taken under it.
    fn read(&mut self, id: u64, heap: usize, total: usize) -> Vec<Arc<PiJournal>> {
        self.reads += 1;
        let Some(reader) = self.readers.get_mut(&id) else {
            return Vec::new();
        };
        self.heap = self.heap - reader.heap + heap;
        reader.heap = heap;
        reader.read = self.reads;
        reader.used = tokio::time::Instant::now();
        let mut dropped = Vec::new();
        while self.heap > total {
            let oldest = self
                .readers
                .iter()
                .filter(|(other, kept)| **other != id && kept.heap > 0)
                .min_by_key(|(_, kept)| kept.read)
                .map(|(other, _)| *other)
                .unwrap_or(id);
            let Some(kept) = self.readers.get_mut(&oldest) else {
                break;
            };
            if kept.heap == 0 {
                break;
            }
            self.heap -= kept.heap;
            kept.heap = 0;
            if let Some(reader) = kept.reader.upgrade() {
                dropped.push(reader);
            }
        }
        dropped
    }
}

/// Page failures belong to the module run, not an open reader: reopening a session
/// must not repeat its warning or reset the health counter.
#[derive(Default)]
pub struct NumberFillPages {
    warned: Mutex<HashSet<String>>,
    fallbacks: AtomicU64,
    /// The reasons logged by fallbacks, for tests that check the diagnostic as well
    /// as the counter.
    #[cfg(any(test, feature = "test-seams"))]
    pub reasons: Mutex<Vec<String>>,
}

impl NumberFillPages {
    pub(crate) fn fallbacks(&self) -> u64 {
        self.fallbacks.load(Ordering::Relaxed)
    }

    pub fn fallback(&self, session: &str, reason: &str) {
        self.fallbacks.fetch_add(1, Ordering::Relaxed);
        #[cfg(any(test, feature = "test-seams"))]
        self.reasons.lock().unwrap().push(reason.to_owned());
        tracing::debug!(target: "compaction", session, reason,
            "number fill page read fell back to message ids");
        if self
            .warned
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(session.to_owned())
        {
            tracing::warn!(target: "compaction", session, reason,
                "number_fill_page_fallbacks: old part numbers are being filled by message id because a host page could not be used");
        }
    }
}

impl HarnessContent for PiJournal {
    fn profile(&self) -> &'static str {
        crate::compaction::PI_SERIALIZER_PROFILE
    }

    fn transcript(&self) -> Result<Vec<Value>, String> {
        Ok(self
            .transcript_after(None)?
            .unwrap_or_default()
            .into_iter()
            .map(Row::unwrap_or_clone)
            .collect())
    }

    /// Reads only the journal lines on the active path after `after`, so a step's read
    /// follows its window, not the whole journal; and serves only the entries new since
    /// the last read of the same window, sharing the rows it served before.
    fn transcript_after(&self, after: Option<&str>) -> Result<Option<Vec<Row>>, String> {
        self.read_within(after, kept_windows_limit())
    }

    fn let_go(&self, unused_for: std::time::Duration) {
        let unused = PI_KEPT
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .unused(self.id, unused_for);
        if unused {
            self.journal
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .forget_served();
        }
    }

    fn messages(&self, mids: &[&str]) -> Result<HashMap<String, Value>, String> {
        use cortexkit_role_llm_runner::serializer_profile::{pi_served_body, PiEdit};
        #[cfg(any(test, feature = "test-seams"))]
        if !mids.is_empty() {
            check_history_read(&self.native)?;
        }
        let found = self
            .journal
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .entries(mids)
            .map_err(|error| format!("harness store unreadable: {error}"))?;
        let mut out = HashMap::with_capacity(found.len());
        for (id, found) in found {
            let edit = match &found.last_edit {
                None => PiEdit::None,
                Some(edit) if edit["replacement"].is_null() => PiEdit::Removed,
                Some(edit) => PiEdit::Replaced(&edit["replacement"]),
            };
            // Served as the runner stored it: without the module's command mark, which
            // goes before any edit applies (`window_ingest::pi_served`).
            let mut entry = found.entry;
            super::entry_codec::pi_delivery::unmark_entry(&mut entry);
            omit_pi_tool_display(&mut entry);
            let served = pi_served_body(&entry, edit)
                .map_err(|error| format!("Pi entry {id} unreadable: {error}"))?;
            out.insert(id, served);
        }
        Ok(out)
    }
}

impl PiJournal {
    /// [`HarnessContent::transcript_after`], with every reader's kept rows held within
    /// `total` bytes together ([`PiKept`]). The journal is read on the calling thread.
    pub fn read_within(
        &self,
        after: Option<&str>,
        total: usize,
    ) -> Result<Option<Vec<Row>>, String> {
        use cortexkit_role_llm_runner::serializer_profile::{pi_served_body, PiEdit};
        #[cfg(any(test, feature = "test-seams"))]
        check_history_read(&self.native)?;
        let serve = |mut entry: Value, last_edit: Option<&Value>| {
            let message = matches!(
                entry["type"].as_str(),
                Some("message" | "custom_message" | "branch_summary")
            );
            let served = if message {
                let edit = match last_edit {
                    None => PiEdit::None,
                    Some(edit) if edit["replacement"].is_null() => PiEdit::Removed,
                    Some(edit) => PiEdit::Replaced(&edit["replacement"]),
                };
                // Served as the runner stored it: without the module's command mark, which
                // goes before any edit applies (`window_ingest::pi_served`).
                super::entry_codec::pi_delivery::unmark_entry(&mut entry);
                omit_pi_tool_display(&mut entry);
                pi_served_body(&entry, edit)
                    .map_err(|error| format!("Pi entry {} unreadable: {error}", entry["id"]))?
            } else {
                entry
            };
            let heap = kept_row_heap(&served);
            Ok((served, heap))
        };
        let (rows, heap) = {
            let mut journal = self.journal.lock().unwrap_or_else(|p| p.into_inner());
            let rows = journal
                .served_after(after, &serve)
                .map_err(|error| match error {
                    PiReadError::Served(reason) => reason,
                    PiReadError::Unreadable(error) => format!("harness store unreadable: {error}"),
                })?;
            (rows, journal.served_heap())
        };
        let dropped = PI_KEPT
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .read(self.id, heap, total);
        for reader in dropped {
            reader
                .journal
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .forget_served();
        }
        Ok(rows)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pi_tool_display_does_not_change_served_rows_or_their_seals() {
        let body = json!({"type":"message","id":"result","message":{"role":"toolResult",
            "toolCallId":"call","content":[{"type":"text","text":"model text"}]}});
        for plain in [body.clone(), {
            let mut plain = body;
            plain["message"]["details"] = json!({"truncation":{"truncated":false}});
            plain
        }] {
            let mut shown = plain.clone();
            shown["message"]["details"]["cortexkit/harness-display"] =
                json!({"diff":"display only"});
            let sealed = entry_digest(&plain);
            assert_eq!(
                served_message("pi", Cleaning::EverySign, &plain).unwrap(),
                plain
            );
            assert_eq!(
                served_message("pi", Cleaning::EverySign, &shown).unwrap(),
                plain
            );
            assert_eq!(
                served_if_unchanged("pi", Cleaning::EverySign, &shown, &sealed).unwrap(),
                Some(plain)
            );
            shown["message"]["content"][0]["text"] = json!("changed text");
            assert!(
                served_if_unchanged("pi", Cleaning::EverySign, &shown, &sealed)
                    .unwrap()
                    .is_none()
            );
        }
    }

    #[test]
    fn the_opencode_strip_list_leaves_out_only_a_user_messages_summary() {
        let user =
            json!({"info": {"id": "m1", "role": "user", "summary": {"diffs": []}}, "parts": []});
        let served = served_message("opencode-aisdk", Cleaning::AsWritten, &user).unwrap();
        assert_eq!(
            served,
            json!({"info": {"id": "m1", "role": "user"}, "parts": []})
        );
        assert!(carries_stripped("opencode-aisdk", &user).unwrap());
        // An assistant's summary flag is model-visible bookkeeping OpenCode set itself.
        let assistant =
            json!({"info": {"id": "m2", "role": "assistant", "summary": true}, "parts": []});
        assert_eq!(
            served_message("opencode-aisdk", Cleaning::AsWritten, &assistant).unwrap(),
            assistant
        );
        assert!(!carries_stripped("opencode-aisdk", &assistant).unwrap());
        // Other profiles strip nothing, and a profile the contract doesn't name is refused.
        assert_eq!(
            served_message("pi", Cleaning::AsWritten, &user).unwrap(),
            user
        );
        assert!(served_message("unknown-profile", Cleaning::AsWritten, &user).is_err());
    }

    #[test]
    fn opencode2_reads_retry_bookkeeping_only_when_the_recorded_seal_covers_it() {
        let body = json!({
            "id": "a1", "type": "assistant", "finish": "error",
            "metadata": {"retry": "kept"}, "content": [{"type": "text", "text": "partial"}]
        });
        let mut with_retry = body.clone();
        with_retry["retry"] = json!({"attempt": 2, "at": 1234,
            "error": {"type": "provider.invalid-output", "message": "stream ended"}});
        let new_seal = entry_digest(&body);
        let legacy_seal = entry_digest(&with_retry);
        let read = |row: &Value, seal: &str| {
            served_if_unchanged("opencode-v2", Cleaning::AsWritten, row, seal).unwrap()
        };

        assert_eq!(read(&with_retry, &new_seal), Some(body.clone()));
        assert_eq!(read(&body, &new_seal), Some(body.clone()));
        assert_eq!(read(&with_retry, &legacy_seal), Some(with_retry.clone()));
        assert_eq!(read(&body, &legacy_seal), None);

        let mut edited = with_retry.clone();
        edited["content"][0]["text"] = json!("changed");
        assert_eq!(read(&edited, &new_seal), None);
        omit_opencode2_retry(&mut with_retry);
        assert_eq!(with_retry, body);
    }

    /// In a session whose requests render tag numbers, a model reply is served cleaned
    /// of the tag it echoed, on OpenCode 2 and Pi alike; a person's text, a tool's
    /// output and a reply from a session that renders no numbers are served as stored.
    /// A message digested before replies were cleaned still reads as unchanged.
    #[test]
    fn a_reply_is_served_cleaned_only_where_tags_render() {
        let sign = '\u{a7}';
        let echoed = format!("{sign}35{sign} ok");
        let reply = json!({"id": "a1", "type": "assistant", "time": {"created": 1},
            "content": [{"type": "text", "text": echoed}, {"type": "reasoning", "text": echoed}]});
        let served = served_message("opencode-v2", Cleaning::EverySign, &reply).unwrap();
        assert_eq!(served["content"][0]["text"], "ok");
        assert_eq!(
            served["content"][1]["text"], echoed,
            "reasoning is shown as written"
        );
        assert_eq!(
            served_message("opencode-v2", Cleaning::AsWritten, &reply).unwrap(),
            reply
        );
        let typed = json!({"id": "u1", "type": "user", "text": format!("{sign}1{sign} is it")});
        assert_eq!(
            served_message("opencode-v2", Cleaning::EverySign, &typed).unwrap(),
            typed
        );
        let pi = json!({"type": "message", "id": "e1", "message": {"role": "assistant",
            "content": [{"type": "text", "text": echoed}]}});
        assert_eq!(
            served_message("pi", Cleaning::EverySign, &pi).unwrap()["message"]["content"][0]
                ["text"],
            "ok"
        );
        let result = json!({"type": "message", "id": "e2", "message": {"role": "toolResult",
            "content": [{"type": "text", "text": echoed}]}});
        assert_eq!(
            served_message("pi", Cleaning::EverySign, &result).unwrap(),
            result
        );
        // A digest taken before cleaning, over the strip list's form, still matches.
        let legacy = super::super::transcript::digest(&reply);
        assert_eq!(
            served_if_unchanged("opencode-v2", Cleaning::EverySign, &reply, &legacy).unwrap(),
            Some(served.clone())
        );
        let current = super::super::transcript::digest(&served);
        assert!(
            served_if_unchanged("opencode-v2", Cleaning::EverySign, &reply, &current)
                .unwrap()
                .is_some()
        );
        assert!(
            served_if_unchanged("opencode-v2", Cleaning::EverySign, &reply, "other")
                .unwrap()
                .is_none()
        );
    }

    /// On every host, a reply whose digest was taken under the earlier cleaning rule is
    /// still recognised as the same message, and is served in its earlier text until it
    /// is moved to the current rule's digest. This is the comparison each host's intake
    /// makes too, so a session file or store holding such a reply is not taken for a
    /// changed one and stored again. A session that doesn't clean its replies knows no
    /// earlier cleaning.
    #[test]
    fn a_reply_sealed_under_the_earlier_cleaning_is_the_same_message_on_every_host() {
        let sign = '\u{a7}';
        let written = format!("{sign}7{sign} Done {sign}3{sign}. The file {sign}4{sign} holds it");
        let text = |written: &str| json!([{"type": "text", "text": written}]);
        let replies = [
            (
                "opencode-v2",
                json!({"id": "a1", "type": "assistant", "time": {"created": 1},
                    "content": text(&written)}),
                "/content/0/text",
            ),
            (
                "pi",
                json!({"type": "message", "id": "e1",
                    "message": {"role": "assistant", "content": text(&written)}}),
                "/message/content/0/text",
            ),
            (
                crate::compaction::ANTHROPIC_SERIALIZER_PROFILE,
                json!({"role": "assistant", "content": text(&written)}),
                "/content/0/text",
            ),
        ];
        for (profile, reply, at) in replies {
            let before = served_cleaned_before(profile, &reply).unwrap();
            let now = served_message(profile, Cleaning::EverySign, &reply).unwrap();
            assert_eq!(before.pointer(at).unwrap(), "Done . The file  holds it");
            assert_eq!(now.pointer(at).unwrap(), "Done. The file holds it");
            assert_eq!(
                served_with_seal(profile, Cleaning::EverySign, &reply, &entry_digest(&before))
                    .unwrap(),
                Some((before.clone(), Sealed::Earlier { retexted: true })),
                "{profile}"
            );
            assert_eq!(
                served_with_seal(profile, Cleaning::EverySign, &reply, &entry_digest(&now))
                    .unwrap(),
                Some((now.clone(), Sealed::Current)),
                "{profile}"
            );
            // Taken in before replies were cleaned at all: an earlier form too. Readers
            // were shown the earlier rule's text for it, so that stays the text served.
            let uncleaned = served_message(profile, Cleaning::AsWritten, &reply).unwrap();
            assert_eq!(
                served_with_seal(
                    profile,
                    Cleaning::EverySign,
                    &reply,
                    &entry_digest(&uncleaned)
                )
                .unwrap(),
                Some((before.clone(), Sealed::Earlier { retexted: true })),
                "{profile}"
            );
            assert_eq!(
                served_with_seal(profile, Cleaning::AsWritten, &reply, &entry_digest(&before))
                    .unwrap(),
                None,
                "{profile}"
            );
        }
        // A reply the two rules clean alike was never served in another text.
        let plain = json!({"id": "a2", "type": "assistant", "time": {"created": 1},
            "content": text(&format!("{sign}7{sign} ok"))});
        let uncleaned = served_message("opencode-v2", Cleaning::AsWritten, &plain).unwrap();
        assert_eq!(
            served_with_seal(
                "opencode-v2",
                Cleaning::EverySign,
                &plain,
                &entry_digest(&uncleaned)
            )
            .unwrap()
            .map(|(_, sealed)| sealed),
            Some(Sealed::Earlier { retexted: false })
        );
    }

    /// A session goes from one rule to the other at one message, and each reply keeps the form it
    /// was stored in, whichever rule a read expects.
    #[test]
    fn a_reply_is_read_by_the_rule_it_was_stored_by() {
        let reply = |text: &str| {
            json!({"id": "a1", "type": "assistant", "time": {"created": 1},
                "content": [{"type": "text", "text": text}]})
        };
        let host = reply("§7§ See § 433 BGB.");
        for (rule, shown) in [
            (Cleaning::EverySign, "See  433 BGB."),
            (Cleaning::CopiedNumbers, "See § 433 BGB."),
        ] {
            let served = reply(shown);
            assert_eq!(served_message("opencode-v2", rule, &host).unwrap(), served);
            for expected in [Cleaning::EverySign, Cleaning::CopiedNumbers] {
                assert_eq!(
                    served_with_seal("opencode-v2", expected, &host, &entry_digest(&served))
                        .unwrap(),
                    Some((served.clone(), Sealed::Current)),
                    "{rule:?} read as {expected:?}"
                );
            }
        }
    }

    /// An answer with calls that a build up to 0.1.0 stored before it was sent back carries the
    /// digest of a form that named the model as each call's caller. It is still that answer,
    /// and it is served as answers are now.
    #[test]
    fn an_answer_stored_with_its_calls_callers_is_still_read() {
        let now = json!({"role": "assistant", "content": [
            {"type": "text", "text": "Looking."},
            {"type": "tool_use", "id": "toolu_1", "name": "echo", "input": {"text": "hi"}},
            {"type": "tool_use", "id": "toolu_2", "name": "echo", "input": {"text": "ho"}},
        ]});
        let mut before = now.clone();
        for call in [1, 2] {
            before["content"][call]["caller"] = json!({"type": "direct"});
        }
        let profile = crate::compaction::ANTHROPIC_SERIALIZER_PROFILE;
        for cleaning in [Cleaning::AsWritten, Cleaning::EverySign] {
            assert_eq!(
                served_with_seal(profile, cleaning, &now, &entry_digest(&before)).unwrap(),
                Some((now.clone(), Sealed::Earlier { retexted: false }))
            );
            assert_eq!(
                served_with_seal(profile, cleaning, &now, &entry_digest(&now)).unwrap(),
                Some((now.clone(), Sealed::Current))
            );
        }
        // Another change is still a change.
        before["content"][1]["input"] = json!({"text": "other"});
        assert_eq!(
            served_with_seal(profile, Cleaning::EverySign, &now, &entry_digest(&before)).unwrap(),
            None
        );
    }
}
