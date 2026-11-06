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
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock};

/// Where one session's messages live in its harness's store.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "harness", rename_all = "snake_case", deny_unknown_fields)]
pub enum ContentLocator {
    /// An OpenCode 1 database file and the native session id inside it.
    Opencode { database: PathBuf, session: String },
    /// A Pi session's JSONL journal and the session id its header names.
    Pi { file: PathBuf, session: String },
    /// A session on the module's shared OpenCode 2 server, read through its HTTP API.
    /// `server` is that server's state folder, which names it across restarts.
    Opencode2 { session: String, server: String },
    /// A Claude Code session file, read through the request journal Claude Code writes
    /// into it, and the session id it belongs to.
    ClaudeCode { file: PathBuf, session: String },
}

impl ContentLocator {
    pub(crate) fn harness(&self) -> &'static str {
        match self {
            Self::Opencode { .. } => "opencode",
            Self::Pi { .. } => "pi",
            Self::Opencode2 { .. } => crate::opencode2::HARNESS,
            Self::ClaudeCode { .. } => crate::claude_code::HARNESS,
        }
    }

    /// Whether the harness has stored a message by the time it reports it. OpenCode
    /// writes a message's rows before its plugin sees it finished. Pi writes nothing to
    /// a new session's journal until the session's first assistant message, so a
    /// message it reports may not be on disk yet: the runner keeps such a body until
    /// the journal holds the same message. A Claude Code message is handed to the runner
    /// only once the session file's journal holds it.
    pub(crate) fn stored_before_report(&self) -> bool {
        match self {
            Self::Opencode { .. } | Self::Opencode2 { .. } | Self::ClaudeCode { .. } => true,
            Self::Pi { .. } => false,
        }
    }
}

/// Reads one session's messages from its harness's store.
pub(crate) trait HarnessContent: Send + Sync {
    /// Each named message as the harness stores it, before the strip list, keyed by
    /// message id. A message the store doesn't hold is absent from the answer. It blocks
    /// the calling thread until the harness answers; a caller that can wait without
    /// holding its thread uses [`Self::messages_later`].
    fn messages(&self, mids: &[&str]) -> Result<HashMap<String, Value>, String>;
    /// [`Self::messages`], awaited instead of blocking the calling thread. A harness read
    /// over HTTP (OpenCode 2's) runs on its own runtime and is awaited here. By default
    /// the read happens before the answer is returned, which suits a local file read.
    fn messages_later(
        &self,
        mids: Vec<String>,
    ) -> futures_util::future::BoxFuture<'static, Result<HashMap<String, Value>, String>> {
        let mids: Vec<&str> = mids.iter().map(String::as_str).collect();
        Box::pin(std::future::ready(self.messages(&mids)))
    }
    /// The serializer profile whose strip list gives a message's served form.
    fn profile(&self) -> &'static str;
    /// Every entry on the session's active path, oldest first, messages in their served
    /// form and the harness's own control entries (a compaction it wrote) as stored: what
    /// a host that doesn't list its own transcript is read from.
    fn transcript(&self) -> Result<Vec<Value>, String> {
        Err("this harness's store doesn't list a session's transcript".into())
    }
    /// The entries after entry `after` on the session's active path (all of them when
    /// `after` is `None`), as [`Self::transcript`] gives them; `None` when `after` isn't on
    /// the path any more.
    fn transcript_after(&self, after: Option<&str>) -> Result<Option<Vec<Value>>, String> {
        Ok(rows_after(&self.transcript()?, after))
    }
}

/// `rows` after the one whose `id` is `after` (all of them when `after` is `None`);
/// `None` when no row has that id.
pub(crate) fn rows_after(rows: &[Value], after: Option<&str>) -> Option<Vec<Value>> {
    let start = match after {
        None => 0,
        Some(after) => {
            rows.iter()
                .position(|row| row["id"].as_str() == Some(after))?
                + 1
        }
    };
    Some(rows[start..].to_vec())
}

/// A message's served form: the stored message under `profile`'s strip list (the
/// contract's `served_bytes::served_body`), without the members the harness adds after
/// the fact for its own bookkeeping, and, when `cleans_replies`, with each text part of
/// a model reply cleaned of the tag notation the model echoed (`clean_reply`, the rule
/// the compaction view library maps replies with). The harness stores a reply exactly
/// as the model wrote it, `§32§ ` prefix included, and keeps it; every read serves it
/// cleaned. A person's text, a tool's output and every other message are served as
/// stored. A profile the contract doesn't name is refused, so a session is never
/// rebuilt by the wrong rule.
pub(crate) fn served_message(
    profile: &str,
    cleans_replies: bool,
    message: &Value,
) -> Result<Value, String> {
    let mut served = cortexkit_role_llm_runner::served_bytes::served_body(profile, message, true)
        .map_err(|error| error.to_string())?;
    if cleans_replies {
        clean_reply_text(profile, &mut served);
    }
    Ok(served)
}

/// Clean each text part of a model reply in place, in `profile`'s message shape.
fn clean_reply_text(profile: &str, message: &mut Value) {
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
            let cleaned = cortexkit_compaction_view::clean::clean_reply(text).text;
            part["text"] = Value::String(cleaned);
        }
    }
}

/// The served form of `host` (a message as the harness stores it), when it is still
/// the message that was served under `digest`. A message ingested before replies were
/// served cleaned had its digest taken over the strip list's form alone; it is still
/// the same message when that form matches, and it is served cleaned all the same.
pub(crate) fn served_if_unchanged(
    profile: &str,
    cleans_replies: bool,
    host: &Value,
    digest: &str,
) -> Result<Option<Value>, String> {
    let served = served_message(profile, cleans_replies, host)?;
    if super::transcript::digest(&served) == digest {
        return Ok(Some(served));
    }
    if cleans_replies && super::transcript::digest(&served_message(profile, false, host)?) == digest
    {
        return Ok(Some(served));
    }
    Ok(None)
}

/// Whether `message` carries a member `profile`'s strip list leaves out.
pub(crate) fn carries_stripped(profile: &str, message: &Value) -> Result<bool, String> {
    Ok(served_message(profile, false, message)? != *message)
}

/// Open readers, one per session, so a read doesn't reopen the harness's database.
#[derive(Default)]
pub(crate) struct ContentSources {
    open: Mutex<HashMap<String, Arc<dyn HarnessContent>>>,
    /// Whether each session's model replies are served cleaned
    /// ([`crate::runner::SessionRecord::cleans_replies`]), fixed for the session's life.
    cleans: Mutex<HashMap<String, bool>>,
    /// Bodies read lately that reads ask for again and again ([`BodyCache`]).
    pub(crate) bodies: Arc<BodyCache>,
}

impl ContentSources {
    /// `session_ref`'s reader, when one is already open.
    pub(crate) fn open_reader(&self, session_ref: &str) -> Option<Arc<dyn HarnessContent>> {
        self.open
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(session_ref)
            .cloned()
    }

    /// The reader for `session_ref`, opened from `locator` the first time.
    pub(crate) fn reader(
        &self,
        session_ref: &str,
        locator: &ContentLocator,
    ) -> Result<Arc<dyn HarnessContent>, String> {
        let mut open = self.open.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(reader) = open.get(session_ref) {
            return Ok(reader.clone());
        }
        let reader: Arc<dyn HarnessContent> = match locator {
            ContentLocator::Opencode { database, session } => {
                Arc::new(OpenCode::new(database.clone(), session.clone()))
            }
            ContentLocator::Pi { file, session } => Arc::new(PiJournal {
                journal: Mutex::new(thalamus_harness_pi::content::Journal::new(file, session)),
            }),
            ContentLocator::Opencode2 { session, server } => Arc::new(Opencode2 {
                session: session.clone(),
                server: server.clone(),
            }),
            ContentLocator::ClaudeCode { file, .. } => claude_code_journal(file),
        };
        open.insert(session_ref.to_owned(), reader.clone());
        Ok(reader)
    }

    /// Forget `session_ref`'s reader, after its locator changed or the session ended.
    pub(crate) fn forget(&self, session_ref: &str) {
        self.open
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(session_ref);
        self.cleans
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(session_ref);
        self.bodies.forget(session_ref);
    }

    /// Whether `session_ref` serves its replies cleaned, once known.
    pub(crate) fn cleans(&self, session_ref: &str) -> Option<bool> {
        self.cleans
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(session_ref)
            .copied()
    }

    pub(crate) fn remember_cleans(&self, session_ref: &str, cleans: bool) {
        self.cleans
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(session_ref.to_owned(), cleans);
    }
}

/// How many bodies [`BodyCache`] keeps, across every session.
const CACHED_BODIES: usize = 32;
/// The largest body [`BodyCache`] keeps; a larger one (a reply carrying media, say) is
/// read from the harness each time.
const CACHED_BODY_BYTES: usize = 256 * 1024;

/// One cached body's key: the session, the message, the digest the read that served the
/// body checked it against, and whether that read served replies cleaned.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct BodyKey {
    pub session_ref: String,
    pub mid: String,
    pub digest: String,
    pub cleans: bool,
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

/// OpenCode 1: messages and parts in its SQLite database, read the way OpenCode's own
/// reader builds them (`message-v2.ts`): `info` is the message row's data with `id` and
/// `sessionID`, and each part's data gains `id`, `sessionID` and `messageID`, parts in
/// id order.
struct OpenCode {
    database: PathBuf,
    session: String,
    reader: Mutex<Option<crate::host_db::Reader>>,
}

impl OpenCode {
    fn new(database: PathBuf, session: String) -> Self {
        Self {
            database,
            session,
            reader: Mutex::new(None),
        }
    }
}

/// How many message ids one query names; well under SQLite's variable limit.
const IDS_PER_QUERY: usize = 256;

impl HarnessContent for OpenCode {
    fn profile(&self) -> &'static str {
        crate::compaction::SERIALIZER_PROFILE
    }

    fn messages(&self, mids: &[&str]) -> Result<HashMap<String, Value>, String> {
        let mut out = HashMap::new();
        if mids.is_empty() {
            return Ok(out);
        }
        let mut slot = self.reader.lock().unwrap_or_else(|p| p.into_inner());
        if slot.is_none() {
            *slot = Some(
                crate::host_db::open_readonly(&self.database)
                    .map_err(|e| format!("harness store unreadable: {e}"))?,
            );
        }
        let reader = slot.as_ref().expect("opened above");
        let read = reader.read(|conn| {
            for chunk in mids.chunks(IDS_PER_QUERY) {
                let marks = vec!["?"; chunk.len()].join(",");
                let mut infos: HashMap<String, Map<String, Value>> = HashMap::new();
                let mut statement = conn.prepare(&format!(
                    "SELECT id, data FROM message WHERE session_id=? AND id IN ({marks})"
                ))?;
                let params = std::iter::once(&self.session as &dyn rusqlite::ToSql)
                    .chain(chunk.iter().map(|m| m as &dyn rusqlite::ToSql));
                let mut rows = statement.query(rusqlite::params_from_iter(params))?;
                while let Some(row) = rows.next()? {
                    let id: String = row.get(0)?;
                    let data: String = row.get(1)?;
                    let mut info: Map<String, Value> = serde_json::from_str(&data)
                        .map_err(|_| format!("message {id} is not JSON"))?;
                    info.insert("id".into(), json!(id));
                    info.insert("sessionID".into(), json!(self.session));
                    infos.insert(id, info);
                }
                let mut parts: HashMap<String, Vec<Value>> = HashMap::new();
                let mut statement = conn.prepare(&format!(
                    "SELECT message_id, id, data FROM part WHERE session_id=? AND message_id IN ({marks}) ORDER BY message_id, id"
                ))?;
                let params = std::iter::once(&self.session as &dyn rusqlite::ToSql)
                    .chain(chunk.iter().map(|m| m as &dyn rusqlite::ToSql));
                let mut rows = statement.query(rusqlite::params_from_iter(params))?;
                while let Some(row) = rows.next()? {
                    let message: String = row.get(0)?;
                    let id: String = row.get(1)?;
                    let data: String = row.get(2)?;
                    let mut part: Map<String, Value> = serde_json::from_str(&data)
                        .map_err(|_| format!("part {id} is not JSON"))?;
                    part.insert("id".into(), json!(id));
                    part.insert("sessionID".into(), json!(self.session));
                    part.insert("messageID".into(), json!(message));
                    parts.entry(message).or_default().push(Value::Object(part));
                }
                for (id, info) in infos {
                    let parts = parts.remove(&id).unwrap_or_default();
                    out.insert(id, json!({"info": info, "parts": parts}));
                }
            }
            Ok(())
        });
        if let Err(error) = read {
            // A reader that failed may hold a stale file view; reopen on the next read.
            *slot = None;
            return Err(format!("harness store unreadable: {error}"));
        }
        Ok(out)
    }
}

/// Pi: entries in the session's JSONL journal, on its active path. A read serves an
/// entry with the active path's last `context_edit` of it applied, if one exists: the
/// edit's replacement content stands in for the entry's own, and a null replacement
/// removes it. That is the body every runner serves for a Pi entry (llm-runner's
/// `serializer_profile::pi_served_body`).
struct PiJournal {
    journal: Mutex<thalamus_harness_pi::content::Journal>,
}

/// A reader of Pi session `session`'s journal `file`: the same reader the runner opens
/// for a Pi session it hosts, so a copy read offline gives the same entries.
pub(crate) fn pi_journal(file: &std::path::Path, session: &str) -> Arc<dyn HarnessContent> {
    Arc::new(PiJournal {
        journal: Mutex::new(thalamus_harness_pi::content::Journal::new(file, session)),
    })
}

/// Claude Code: each message read back from the session file by its content hash, through
/// the request journal Claude Code keeps there ([`crate::claude_code::journal`]). The
/// reader follows the file as it grows: each read first takes in the lines appended since
/// the last one.
struct ClaudeCodeJournal {
    journal: Mutex<crate::claude_code::journal::Journal>,
}

/// A reader of the Claude Code session file `file`.
pub(crate) fn claude_code_journal(file: &std::path::Path) -> Arc<dyn HarnessContent> {
    Arc::new(ClaudeCodeJournal {
        journal: Mutex::new(crate::claude_code::journal::Journal::new(file)),
    })
}

impl HarnessContent for ClaudeCodeJournal {
    fn profile(&self) -> &'static str {
        crate::compaction::ANTHROPIC_SERIALIZER_PROFILE
    }

    fn messages(&self, mids: &[&str]) -> Result<HashMap<String, Value>, String> {
        let mut journal = self.journal.lock().unwrap_or_else(|p| p.into_inner());
        journal
            .refresh()
            .map_err(|error| format!("harness store unreadable: {error}"))?;
        journal
            .bodies(mids)
            .map_err(|error| format!("harness store unreadable: {error}"))
    }
}

/// OpenCode 2: messages as the module's shared server serves them over HTTP, which decodes
/// its tables (rows, parts and stored media) the way its own readers do. Reads run on
/// one long-lived runtime over one client per server ([`shared_client`]).
struct Opencode2 {
    session: String,
    server: String,
}

/// How many messages one read asks the OpenCode 2 server for at once.
const READS_AT_ONCE: usize = 4;

/// `mids` from the OpenCode 2 server, a few reads at a time over the client's pooled
/// connections. Asking for them all at once opens one connection per message, and each
/// one the client closes stays reserved for a while afterwards (TIME_WAIT), so a large
/// read can use up the machine's local ports and refuse every new connection on it.
async fn read_messages(
    client: &thalamus_harness_opencode::v2::Client,
    session: &str,
    mids: &[String],
) -> Result<HashMap<String, Value>, String> {
    use futures_util::StreamExt;
    // Each read owns its id, so the whole read can run on another runtime's task.
    let found: Vec<_> = futures_util::stream::iter(
        mids.iter()
            .cloned()
            .map(|mid| async move { client.message(session, &mid).await }),
    )
    .buffered(READS_AT_ONCE)
    .collect()
    .await;
    let mut out = HashMap::with_capacity(mids.len());
    for (mid, found) in mids.iter().zip(found) {
        match found {
            Ok(Some(message)) => {
                out.insert(mid.clone(), message);
            }
            Ok(None) => {}
            Err(error) => return Err(format!("harness store unreadable: {error}")),
        }
    }
    Ok(out)
}

impl HarnessContent for Opencode2 {
    fn profile(&self) -> &'static str {
        crate::compaction::OPENCODE2_SERIALIZER_PROFILE
    }

    fn messages(&self, mids: &[&str]) -> Result<HashMap<String, Value>, String> {
        if mids.is_empty() {
            return Ok(HashMap::new());
        }
        let client = self.client()?;
        let mids: Vec<String> = mids.iter().map(|mid| (*mid).to_owned()).collect();
        let session = self.session.clone();
        let (sent, received) = std::sync::mpsc::channel();
        reader_runtime()?.spawn(async move {
            let _ = sent.send(read_messages(&client, &session, &mids).await);
        });
        received
            .recv()
            .map_err(|_| "harness store unreadable: the read stopped".to_owned())?
    }

    fn messages_later(
        &self,
        mids: Vec<String>,
    ) -> futures_util::future::BoxFuture<'static, Result<HashMap<String, Value>, String>> {
        let prepared = (!mids.is_empty())
            .then(|| Ok::<_, String>((self.client()?, reader_runtime()?)))
            .transpose();
        let session = self.session.clone();
        Box::pin(async move {
            let Some((client, runtime)) = prepared? else {
                return Ok(HashMap::new());
            };
            runtime
                .spawn(async move { read_messages(&client, &session, &mids).await })
                .await
                .map_err(|_| "harness store unreadable: the read stopped".to_owned())?
        })
    }
}

impl Opencode2 {
    /// The client every read of this session's server shares ([`shared_client`]).
    fn client(&self) -> Result<Arc<thalamus_harness_opencode::v2::Client>, String> {
        let endpoint = crate::opencode2::server_endpoint(&self.server)
            .ok_or("harness store unreadable: the OpenCode 2 server isn't running")?;
        shared_client(&self.server, endpoint)
    }
}

/// The runtime every OpenCode 2 read runs on, kept for the module's life so the
/// connections its clients open outlive a read. A store read can run on any thread,
/// including one already driving a runtime, so the read is handed to this one.
fn reader_runtime() -> Result<&'static tokio::runtime::Runtime, String> {
    static RUNTIME: OnceLock<Result<tokio::runtime::Runtime, String>> = OnceLock::new();
    RUNTIME
        .get_or_init(|| {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .thread_name("opencode2-reads")
                .enable_all()
                .build()
                .map_err(|error| error.to_string())
        })
        .as_ref()
        .map_err(|error| format!("harness store unreadable: {error}"))
}

/// The client every read of the OpenCode 2 server whose state folder is `server` shares.
/// A client per read would close its connections after each read, and each closed
/// connection holds a local port for a while afterwards (TIME_WAIT), so many reads in a
/// row, such as a restart catching up every session, could use up the machine's ports.
/// The client is replaced when the server's address changes (a new server after a
/// restart).
fn shared_client(
    server: &str,
    endpoint: thalamus_harness_opencode::runner::ServerEndpoint,
) -> Result<Arc<thalamus_harness_opencode::v2::Client>, String> {
    type Shared = HashMap<String, (String, Arc<thalamus_harness_opencode::v2::Client>)>;
    static CLIENTS: OnceLock<Mutex<Shared>> = OnceLock::new();
    let address = format!("{}#{}", endpoint.base_url, endpoint.password);
    let mut clients = CLIENTS
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    match clients.get(server) {
        Some((known, client)) if *known == address => Ok(client.clone()),
        _ => {
            let client = Arc::new(
                thalamus_harness_opencode::v2::Client::new(endpoint)
                    .map_err(|error| error.to_string())?,
            );
            clients.insert(server.to_owned(), (address, client.clone()));
            Ok(client)
        }
    }
}

impl HarnessContent for PiJournal {
    fn profile(&self) -> &'static str {
        crate::compaction::PI_SERIALIZER_PROFILE
    }

    fn transcript(&self) -> Result<Vec<Value>, String> {
        Ok(self.transcript_after(None)?.unwrap_or_default())
    }

    /// Reads only the journal lines on the active path after `after`, so a step's read
    /// follows its window, not the whole journal.
    fn transcript_after(&self, after: Option<&str>) -> Result<Option<Vec<Value>>, String> {
        use cortexkit_role_llm_runner::serializer_profile::{pi_served_body, PiEdit};
        let Some(path) = self
            .journal
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .path_after(after)
            .map_err(|error| format!("harness store unreadable: {error}"))?
        else {
            return Ok(None);
        };
        path.into_iter()
            .map(|found| {
                let message = matches!(
                    found.entry["type"].as_str(),
                    Some("message" | "custom_message" | "branch_summary")
                );
                if !message {
                    return Ok(found.entry);
                }
                let edit = match &found.last_edit {
                    None => PiEdit::None,
                    Some(edit) if edit["replacement"].is_null() => PiEdit::Removed,
                    Some(edit) => PiEdit::Replaced(&edit["replacement"]),
                };
                pi_served_body(&found.entry, edit)
                    .map_err(|error| format!("Pi entry {} unreadable: {error}", found.entry["id"]))
            })
            .collect::<Result<Vec<_>, _>>()
            .map(Some)
    }

    fn messages(&self, mids: &[&str]) -> Result<HashMap<String, Value>, String> {
        use cortexkit_role_llm_runner::serializer_profile::{pi_served_body, PiEdit};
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
            let served = pi_served_body(&found.entry, edit)
                .map_err(|error| format!("Pi entry {id} unreadable: {error}"))?;
            out.insert(id, served);
        }
        Ok(out)
    }
}

#[cfg(test)]
/// A stand-in OpenCode 1 database holding `messages` for native session `session`,
/// in OpenCode's layout: a message row's data without `id` and `sessionID`, a part
/// row's data without `id`, `sessionID` and `messageID`. The connection stays open
/// (and the database in WAL mode) so a test can change rows the way the host does.
pub(crate) fn test_database(
    dir: &std::path::Path,
    session: &str,
    messages: &[Value],
) -> (std::path::PathBuf, rusqlite::Connection) {
    let path = dir.join("opencode.db");
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute_batch(
        "PRAGMA journal_mode=WAL;
         CREATE TABLE session(id TEXT PRIMARY KEY);
         CREATE TABLE message(id TEXT PRIMARY KEY, session_id TEXT NOT NULL, time_created INTEGER NOT NULL, data TEXT NOT NULL);
         CREATE TABLE part(id TEXT PRIMARY KEY, message_id TEXT NOT NULL, session_id TEXT NOT NULL, data TEXT NOT NULL);",
    )
    .unwrap();
    conn.execute("INSERT INTO session VALUES (?1)", [session])
        .unwrap();
    for message in messages {
        put_test_message(&conn, session, message);
    }
    (path, conn)
}

#[cfg(test)]
/// Store `message` of native session `session` in a [`test_database`], as the host does.
pub(crate) fn put_test_message(conn: &rusqlite::Connection, session: &str, message: &Value) {
    let mut info = message["info"].clone();
    let id = info["id"].as_str().unwrap().to_owned();
    info.as_object_mut().unwrap().remove("id");
    info.as_object_mut().unwrap().remove("sessionID");
    conn.execute(
        "INSERT INTO message VALUES (?1,?2,1,?3)",
        rusqlite::params![id, session, info.to_string()],
    )
    .unwrap();
    for part in message["parts"].as_array().unwrap() {
        let mut data = part.clone();
        let part_id = data["id"].as_str().unwrap().to_owned();
        for key in ["id", "sessionID", "messageID"] {
            data.as_object_mut().unwrap().remove(key);
        }
        conn.execute(
            "INSERT INTO part VALUES (?1,?2,?3,?4)",
            rusqlite::params![part_id, id, session, data.to_string()],
        )
        .unwrap();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A read of many messages from the OpenCode 2 server reuses a few connections
    /// instead of opening one per message.
    #[tokio::test]
    async fn an_opencode2_read_reuses_a_few_connections() {
        let accepted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let port = counting_server(accepted.clone()).await;
        let client = thalamus_harness_opencode::v2::Client::new(
            thalamus_harness_opencode::runner::ServerEndpoint {
                base_url: format!("http://127.0.0.1:{port}/"),
                password: "secret".into(),
            },
        )
        .unwrap();
        let mids: Vec<String> = (0..64).map(|n| format!("msg_{n}")).collect();
        let found = read_messages(&client, "ses", &mids).await.unwrap();
        assert_eq!(found.len(), 64);
        let opened = accepted.load(std::sync::atomic::Ordering::SeqCst);
        assert!(opened <= READS_AT_ONCE, "{opened} connections for 64 reads");
    }

    /// Reads one after another of the same server share their connections: the second
    /// read opens none of its own. Each runs as every OpenCode 2 read does, over the
    /// server's shared client on the reader runtime.
    #[test]
    fn opencode2_reads_one_after_another_share_their_connections() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let accepted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let port = runtime.block_on(counting_server(accepted.clone()));
        let endpoint = || thalamus_harness_opencode::runner::ServerEndpoint {
            base_url: format!("http://127.0.0.1:{port}/"),
            password: "secret".into(),
        };
        let mids: Vec<String> = (0..16).map(|n| format!("msg_{n}")).collect();
        let server = format!("shared-reads-{port}");
        for _ in 0..2 {
            let client = shared_client(&server, endpoint()).unwrap();
            let mids = mids.clone();
            let read = reader_runtime()
                .unwrap()
                .spawn(async move { read_messages(&client, "ses", &mids).await });
            let found = runtime.block_on(read).unwrap().unwrap();
            assert_eq!(found.len(), 16);
        }
        let opened = accepted.load(std::sync::atomic::Ordering::SeqCst);
        assert!(
            opened <= READS_AT_ONCE,
            "{opened} connections for two reads"
        );
    }

    /// A stand-in OpenCode 2 server on loopback that answers every request with one
    /// message and counts the connections it accepts. Answers its port.
    async fn counting_server(accepted: Arc<std::sync::atomic::AtomicUsize>) -> u16 {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                accepted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                tokio::spawn(async move {
                    let mut pending = Vec::new();
                    let mut chunk = [0u8; 4096];
                    loop {
                        let Ok(read) = socket.read(&mut chunk).await else {
                            return;
                        };
                        if read == 0 {
                            return;
                        }
                        pending.extend_from_slice(&chunk[..read]);
                        while let Some(end) = pending.windows(4).position(|w| w == b"\r\n\r\n") {
                            pending.drain(..end + 4);
                            let body = br#"{"data":{"id":"m","type":"user"}}"#;
                            let head = format!("HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n", body.len());
                            if socket.write_all(head.as_bytes()).await.is_err()
                                || socket.write_all(body).await.is_err()
                            {
                                return;
                            }
                        }
                    }
                });
            }
        });
        port
    }

    #[test]
    fn the_opencode_strip_list_leaves_out_only_a_user_messages_summary() {
        let user =
            json!({"info": {"id": "m1", "role": "user", "summary": {"diffs": []}}, "parts": []});
        let served = served_message("opencode-aisdk", false, &user).unwrap();
        assert_eq!(
            served,
            json!({"info": {"id": "m1", "role": "user"}, "parts": []})
        );
        assert!(carries_stripped("opencode-aisdk", &user).unwrap());
        // An assistant's summary flag is model-visible bookkeeping OpenCode set itself.
        let assistant =
            json!({"info": {"id": "m2", "role": "assistant", "summary": true}, "parts": []});
        assert_eq!(
            served_message("opencode-aisdk", false, &assistant).unwrap(),
            assistant
        );
        assert!(!carries_stripped("opencode-aisdk", &assistant).unwrap());
        // Other profiles strip nothing, and a profile the contract doesn't name is refused.
        assert_eq!(served_message("pi", false, &user).unwrap(), user);
        assert!(served_message("unknown-profile", false, &user).is_err());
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
        let served = served_message("opencode-v2", true, &reply).unwrap();
        assert_eq!(served["content"][0]["text"], "ok");
        assert_eq!(
            served["content"][1]["text"], echoed,
            "reasoning is shown as written"
        );
        assert_eq!(served_message("opencode-v2", false, &reply).unwrap(), reply);
        let typed = json!({"id": "u1", "type": "user", "text": format!("{sign}1{sign} is it")});
        assert_eq!(served_message("opencode-v2", true, &typed).unwrap(), typed);
        let pi = json!({"type": "message", "id": "e1", "message": {"role": "assistant",
            "content": [{"type": "text", "text": echoed}]}});
        assert_eq!(
            served_message("pi", true, &pi).unwrap()["message"]["content"][0]["text"],
            "ok"
        );
        let result = json!({"type": "message", "id": "e2", "message": {"role": "toolResult",
            "content": [{"type": "text", "text": echoed}]}});
        assert_eq!(served_message("pi", true, &result).unwrap(), result);
        // A digest taken before cleaning, over the strip list's form, still matches.
        let legacy = super::super::transcript::digest(&reply);
        assert_eq!(
            served_if_unchanged("opencode-v2", true, &reply, &legacy).unwrap(),
            Some(served.clone())
        );
        let current = super::super::transcript::digest(&served);
        assert!(served_if_unchanged("opencode-v2", true, &reply, &current)
            .unwrap()
            .is_some());
        assert!(served_if_unchanged("opencode-v2", true, &reply, "other")
            .unwrap()
            .is_none());
    }

    /// A Pi session's entries come back from its journal as the contract serves them:
    /// unedited entries exactly as stored, an edited one under the active path's last edit.
    #[test]
    fn pi_entries_are_read_from_the_journal_under_their_last_edit() {
        use std::io::Write;
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("session.jsonl");
        let user = json!({"type":"message","id":"u","parentId":null,"timestamp":"2026-10-31T10:00:00.000Z",
            "message":{"role":"user","content":[{"type":"text","text":"hello"}]}});
        let reply = json!({"type":"message","id":"a","parentId":"u","timestamp":"2026-10-31T10:00:01.000Z",
            "message":{"role":"assistant","content":[{"type":"text","text":"hi"}],"stopReason":"stop"}});
        let edit = json!({"type":"context_edit","id":"e","parentId":"a","targetId":"u",
            "replacement":{"content":[{"type":"text","text":"edited"}]}});
        let mut out = std::fs::File::create(&file).unwrap();
        for line in [
            json!({"type":"session","version":3,"id":"pi-1","cwd":"/p"}),
            user.clone(),
            reply.clone(),
            edit,
        ] {
            writeln!(out, "{line}").unwrap();
        }
        let locator = ContentLocator::Pi {
            file,
            session: "pi-1".into(),
        };
        assert!(!locator.stored_before_report());
        let reader = ContentSources::default().reader("ref", &locator).unwrap();
        assert_eq!(reader.profile(), "pi");
        let found = reader.messages(&["u", "a", "absent"]).unwrap();
        assert_eq!(found["a"], reply, "an unedited entry is served as stored");
        let mut edited = user;
        edited["message"]["content"] = json!([{"type":"text","text":"edited"}]);
        assert_eq!(found["u"], edited);
        assert!(!found.contains_key("absent"));
    }
}
