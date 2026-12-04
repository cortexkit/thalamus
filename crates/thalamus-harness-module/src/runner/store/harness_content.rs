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
#[cfg(test)]
use serde_json::json;
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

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
    /// A Claude Code session file, read through the request journal Claude Code writes
    /// into it, and the session id it belongs to.
    ClaudeCode { file: PathBuf, session: String },
}

impl ContentLocator {
    pub(crate) fn harness(&self) -> &'static str {
        match self {
            Self::Opencode { .. } => "opencode",
            Self::Pi { .. } => "pi",
            Self::Opencode2 { .. } => crate::runner::host::OPENCODE2,
            Self::ClaudeCode { .. } => crate::runner::host::CLAUDE_CODE,
        }
    }

    /// Which of its host's servers holds the session, for a host that runs more than
    /// one. `None` for a host with a single server.
    pub(crate) fn server(&self) -> Option<&str> {
        match self {
            Self::Opencode2 { server, .. } => Some(server),
            _ => None,
        }
    }

    /// Whether a read would have to contact a server that has not published an endpoint.
    pub(crate) fn read_endpoint_unpublished(&self) -> bool {
        match self {
            Self::Opencode2 { server, .. } => crate::opencode2::server_endpoint(server).is_none(),
            _ => false,
        }
    }
}

impl crate::runner::Runner {
    pub(crate) fn recorded_content_locator(
        &self,
        reference: &str,
    ) -> Result<Option<ContentLocator>, crate::Error> {
        self.store.snapshot(reference, |tx| tx.content_locator())
    }
}

/// Reads one session's messages from its harness's store.
pub(crate) trait HarnessContent: Send + Sync {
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
    /// Read the indexed messages of a host run, oldest first, starting just after
    /// `previous` (`None` at the host session's start). The host lists every row, but
    /// the index holds only the rows making up the model's transcript, so pages may
    /// contain other rows to skip. File readers need no pagination; HTTP readers can
    /// use the known position without listing the session from its start.
    /// `full_pages` uses the full bounded page for sparse tool selections, where
    /// user and non-tool messages can sit between the requested ids.
    fn messages_run_later(
        &self,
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
    #[cfg(test)]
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

/// One stored message or entry of a session's transcript as a host or harness store
/// serves it, shared between whoever keeps it and the reads that take it: a read of a
/// kept window then costs a reference count per row rather than a copy of it, and a
/// reader that kept the same row from an earlier read can tell it is unchanged without
/// comparing it whole.
pub(crate) type Row = Arc<Value>;

/// The most memory every session's kept window rows take together, per host that keeps
/// them (the OpenCode 2 host's kept transcripts, and the Pi journal readers' served
/// rows), as [`heap_size`] estimates it. A message takes about 2.4 times its JSON's size
/// once parsed (each small object of a tool call costs more than its text), so this holds
/// 100 sessions each with 4 MiB of window JSON. Past it, the window read longest ago is
/// dropped. That costs memory and time, never correctness: its session reads the window
/// from the host again at its next read, as after a module restart.
pub(crate) const KEPT_WINDOWS_HEAP_BYTES: usize = 1 << 30;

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
pub(crate) fn kept_row_heap(row: &Value) -> usize {
    std::mem::size_of::<Row>()
        + allocation(2 * std::mem::size_of::<usize>() + std::mem::size_of::<Value>())
        + heap_size(row)
}

/// `rows` after the one whose `id` is `after` (all of them when `after` is `None`);
/// `None` when no row has that id.
pub(crate) fn rows_after<R: Clone + std::borrow::Borrow<Value>>(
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
        clean_reply_text(profile, &mut served, Cleaning::Current);
    }
    Ok(served)
}

/// The view library's plan version whose reply cleaning came before the current one's.
/// The two differ only in the space beside a tag removed from the middle of a reply:
/// the earlier rule left it, so a tag between two words cleaned to two spaces, and a
/// tag before a full stop to a space before it. Replies taken in under the earlier
/// rule carry the digest of that form ([`served_with_seal`]).
const EARLIER_CLEANING_PLAN: u32 = 3;

/// Which of the view library's reply-cleaning rules to clean a reply by.
#[derive(Clone, Copy)]
enum Cleaning {
    /// The rule every read and every model request uses.
    Current,
    /// The rule before it, only to recognise a digest taken under it.
    Earlier,
}

/// Clean each text part of a model reply in place, in `profile`'s message shape.
fn clean_reply_text(profile: &str, message: &mut Value, cleaning: Cleaning) {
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
            let cleaned = match cleaning {
                Cleaning::Current => cortexkit_compaction_view::clean::clean_reply(text),
                // The library knows every version up to its own, so the earlier one
                // always answers; the current rule stands in only to keep this total.
                Cleaning::Earlier => cortexkit_compaction_view::clean::clean_reply_for_plan(
                    EARLIER_CLEANING_PLAN,
                    text,
                )
                .unwrap_or_else(|| cortexkit_compaction_view::clean::clean_reply(text)),
            };
            part["text"] = Value::String(cleaned.text);
        }
    }
}

/// A model reply's served form as the earlier cleaning rule gave it
/// ([`EARLIER_CLEANING_PLAN`]). Never served: it exists to recognise a stored digest.
pub(crate) fn served_cleaned_before(profile: &str, message: &Value) -> Result<Value, String> {
    let mut served = cortexkit_role_llm_runner::served_bytes::served_body(profile, message, true)
        .map_err(|error| error.to_string())?;
    clean_reply_text(profile, &mut served, Cleaning::Earlier);
    Ok(served)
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
    cleans_replies: bool,
    host: &Value,
    digest: &str,
) -> Result<Option<(Value, Sealed)>, String> {
    let served = served_message(profile, cleans_replies, host)?;
    if is_digest_of(&served, digest) {
        return Ok(Some((served, Sealed::Current)));
    }
    if !cleans_replies {
        return Ok(None);
    }
    let before = served_cleaned_before(profile, host)?;
    if is_digest_of(&before, digest) || is_digest_of(&served_message(profile, false, host)?, digest)
    {
        let retexted = before != served;
        let shown = if retexted { before } else { served };
        return Ok(Some((shown, Sealed::Earlier { retexted })));
    }
    Ok(None)
}

/// [`served_with_seal`] for a caller that only needs the message.
pub(crate) fn served_if_unchanged(
    profile: &str,
    cleans_replies: bool,
    host: &Value,
    digest: &str,
) -> Result<Option<Value>, String> {
    Ok(served_with_seal(profile, cleans_replies, host, digest)?.map(|(served, _)| served))
}

/// The digest an entry is stored under: the contract's content digest of its served
/// form, the one its codec takes at intake (`DecodedEntry::content_digest`).
pub(crate) fn entry_digest(served: &Value) -> String {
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
    Ok(served_message(profile, false, message)? != *message)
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
pub(crate) struct EarlierSeals(Mutex<HashMap<String, std::collections::BTreeSet<String>>>);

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
#[derive(Default)]
pub(crate) struct ContentSources {
    open: Mutex<HashMap<String, Arc<dyn HarnessContent>>>,
    pub(crate) number_fill_pages: Arc<NumberFillPages>,
    /// Replies whose stored digest names an earlier served form ([`EarlierSeals`]).
    pub(crate) earlier: Arc<EarlierSeals>,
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

    /// The reader for `session_ref`, opened from `locator` the first time, for a session
    /// recorded with host-text rules `host_text_rules` (0 when it was recorded with none;
    /// `runner::host::Launch::host_text_rules`).
    pub(crate) fn reader(
        &self,
        session_ref: &str,
        locator: &ContentLocator,
        host_text_rules: u32,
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
            ContentLocator::Pi { file, session } => pi_journal(file, session),
            ContentLocator::Opencode2 { session, server } => Arc::new(Opencode2 {
                session: session.clone(),
                server: server.clone(),
                pages: self.number_fill_pages.clone(),
            }),
            ContentLocator::ClaudeCode { file, .. } => claude_code_journal(file, host_text_rules),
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
        self.earlier.take(session_ref);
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

    /// Forget whether `session_ref` serves its replies cleaned, after an applied plan
    /// change gave it a compaction item: its requests render tag numbers from then on.
    pub(crate) fn forget_cleans(&self, session_ref: &str) {
        self.cleans
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(session_ref);
    }

    /// Read `session_ref`'s messages from `reader`, a stand-in for its harness.
    #[cfg(test)]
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

/// Pi: entries in the session's JSONL journal, on its active path. A read serves an
/// entry with the active path's last `context_edit` of it applied, if one exists: the
/// edit's replacement content stands in for the entry's own, and a null replacement
/// removes it. That is the body every runner serves for a Pi entry (llm-runner's
/// `serializer_profile::pi_served_body`).
///
/// The rows a read of the session's window serves are kept by the journal reader and
/// shared with the read ([`thalamus_harness_pi::content::Journal::served_after`]), so
/// the next read serves only entries new since and hands the rest back as they are. Every
/// reader's kept rows together stay within [`KEPT_WINDOWS_HEAP_BYTES`] ([`PiKept`]).
struct PiJournal {
    journal: Mutex<thalamus_harness_pi::content::Journal>,
    /// This reader's place in [`PI_KEPT`].
    id: u64,
}

/// A reader of Pi session `session`'s journal `file`: the same reader the runner opens
/// for a Pi session it hosts, so a copy read offline gives the same entries.
pub(crate) fn pi_journal(file: &std::path::Path, session: &str) -> Arc<dyn HarnessContent> {
    pi_reader(file, session)
}

/// [`pi_journal`], as its own type.
fn pi_reader(file: &std::path::Path, session: &str) -> Arc<PiJournal> {
    Arc::new_cyclic(|reader: &std::sync::Weak<PiJournal>| PiJournal {
        journal: Mutex::new(thalamus_harness_pi::content::Journal::new(file, session)),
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
/// window. When they take more than [`KEPT_WINDOWS_HEAP_BYTES`] together, the rows of the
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
    /// When it last read, by [`PiKept::reads`].
    read: u64,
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
            },
        );
        self.next_id
    }

    fn remove(&mut self, id: u64) {
        if let Some(gone) = self.readers.remove(&id) {
            self.heap -= gone.heap;
        }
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

/// Claude Code: each message read back from the session file by its content hash, through
/// the request journal Claude Code keeps there ([`crate::claude_code::journal`]). The
/// reader follows the file as it grows: each read first takes in the lines appended since
/// the last one.
struct ClaudeCodeJournal {
    journal: Mutex<crate::claude_code::journal::Journal>,
}

/// A reader of the Claude Code session file `file`, for a session recorded with host-text
/// rules `rules`: from version 1 on it takes Claude Code's image notes out of every message
/// it reads, as the gateway takes them out of the session's model requests
/// ([`crate::claude_code::journal::image_note`]).
pub(crate) fn claude_code_journal(file: &std::path::Path, rules: u32) -> Arc<dyn HarnessContent> {
    Arc::new(ClaudeCodeJournal {
        journal: Mutex::new(crate::claude_code::journal::Journal::for_session(
            file, rules,
        )),
    })
}

impl HarnessContent for ClaudeCodeJournal {
    #[cfg(test)]
    fn journal_read_bytes(&self) -> (u64, u64) {
        self.journal.lock().unwrap().read_bytes()
    }
    fn transcript_rows(
        &self,
        mids: &[&str],
        max_bytes: usize,
    ) -> Result<HashMap<String, Value>, String> {
        let mut journal = self.journal.lock().map_err(|_| "journal mutex poisoned")?;
        journal.refresh().map_err(|error| error.to_string())?;
        journal
            .transcript_rows_bounded(true, mids, max_bytes)
            .map_err(|error| error.to_string())
    }
    fn entry_facts(
        &self,
        mids: &[&str],
    ) -> Result<HashMap<String, crate::bridge::shim_v4::StepFacts>, String> {
        let mut journal = self.journal.lock().map_err(|_| "journal mutex poisoned")?;
        journal.refresh().map_err(|error| error.to_string())?;
        mids.iter()
            .map(|mid| {
                journal
                    .display_facts(mid)
                    .map(|facts| ((*mid).to_owned(), facts))
                    .map_err(|error| error.to_string())
            })
            .collect()
    }
    fn call_results(&self, mid: &str, calls: &[&str]) -> Result<HashMap<String, Value>, String> {
        let mut journal = self.journal.lock().map_err(|_| "journal mutex poisoned")?;
        journal.refresh().map_err(|error| error.to_string())?;
        let mut results = HashMap::new();
        for call in calls {
            if let Some(block) = journal
                .result_block(mid, call)
                .map_err(|error| error.to_string())?
            {
                results.insert((*call).to_owned(), block);
            }
        }
        Ok(results)
    }
    /// A message's host parts are the blocks Claude Code wrote into it
    /// ([`crate::claude_code::journal::Journal::host_blocks`]), keyed by their position in
    /// the served message, as its stored parts are.
    fn host_parts(
        &self,
        mids: &[&str],
    ) -> Result<HashMap<String, Vec<cortexkit_role_llm_runner::read::HostPart>>, String> {
        use cortexkit_role_llm_runner::read::HostPart;
        let mut journal = self.journal.lock().map_err(|_| "journal mutex poisoned")?;
        journal.refresh().map_err(|error| error.to_string())?;
        let mut found = HashMap::new();
        for mid in mids {
            let blocks = journal
                .host_blocks(mid)
                .map_err(|error| error.to_string())?;
            if blocks.is_empty() {
                continue;
            }
            let parts = blocks
                .into_iter()
                .map(|block| {
                    let part = HostPart::new(block.index.to_string());
                    match block.code {
                        Some(code) => part.with_host_code(code),
                        None => part,
                    }
                })
                .collect();
            found.insert((*mid).to_owned(), parts);
        }
        Ok(found)
    }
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
    pages: Arc<NumberFillPages>,
}

/// Page failures belong to the module run, not an open reader: reopening a session
/// must not repeat its warning or reset the health counter.
#[derive(Default)]
pub(crate) struct NumberFillPages {
    warned: Mutex<HashSet<String>>,
    fallbacks: AtomicU64,
    /// The reasons logged by fallbacks, for tests that check the diagnostic as well
    /// as the counter.
    #[cfg(test)]
    pub(crate) reasons: Mutex<Vec<String>>,
}

impl NumberFillPages {
    pub(crate) fn fallbacks(&self) -> u64 {
        self.fallbacks.load(Ordering::Relaxed)
    }

    fn fallback(&self, session: &str, reason: &str) {
        self.fallbacks.fetch_add(1, Ordering::Relaxed);
        #[cfg(test)]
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

/// OpenCode 2.2.3 hands out this cursor shape, but it is not a documented interface.
/// Its id anchors the host's sequence order, not lexical id order. The host lists
/// every row, including rows outside the model's indexed transcript. Only wanted
/// ids are used, in index order and digest-checked; unusable pages fall back by id,
/// so a changed cursor interface can cost speed but never change served content.
fn number_fill_cursor(previous: &str) -> String {
    use base64::Engine;
    #[derive(Serialize)]
    struct Cursor<'a> {
        id: &'a str,
        order: &'static str,
        direction: &'static str,
    }
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(
        serde_json::to_vec(&Cursor {
            id: previous,
            order: "asc",
            direction: "next",
        })
        .expect("a cursor contains only strings"),
    )
}

async fn read_message_run(
    client: &thalamus_harness_opencode::v2::Client,
    session: &str,
    mids: &[String],
    mut previous: Option<String>,
    pages: &NumberFillPages,
    full_pages: bool,
) -> Result<HashMap<String, Value>, String> {
    let mut out = HashMap::with_capacity(mids.len());
    let wanted: HashMap<&str, usize> = mids
        .iter()
        .enumerate()
        .map(|(at, mid)| (mid.as_str(), at))
        .collect();
    let mut done = 0;
    while done < mids.len() {
        // A few host-only rows usually fit beside the indexed messages without a
        // second request. The bound also applies to pages containing large bodies.
        let limit = if full_pages {
            72
        } else {
            (mids.len() - done + 8).min(72)
        };
        let cursor = previous.as_deref().map(number_fill_cursor);
        let reason = match client
            .messages(session, "asc", cursor.as_deref(), limit as u32)
            .await
        {
            Ok((rows, _)) if rows.is_empty() => "the host returned an empty page".to_owned(),
            Ok((rows, _)) if rows.len() > limit => format!(
                "the host returned {} messages for a limit of {limit}",
                rows.len()
            ),
            Ok((rows, _)) => {
                let last = rows
                    .last()
                    .and_then(|row| row["id"].as_str())
                    .map(str::to_owned);
                let before = done;
                let mut wrong_order = None;
                for row in rows {
                    let Some(&at) = row["id"].as_str().and_then(|id| wanted.get(id)) else {
                        // The host includes control rows the index never took in,
                        // and the page can extend past the end of this wanted run.
                        continue;
                    };
                    if at < done {
                        continue;
                    }
                    if at != done {
                        wrong_order = Some(format!(
                            "wanted message order differs from the index: received {}, expected {}",
                            mids[at], mids[done]
                        ));
                        break;
                    }
                    out.insert(mids[done].clone(), row);
                    done += 1;
                }
                if let Some(reason) = wrong_order {
                    reason
                } else if done == before {
                    "the host page made no progress: none of the still-missing message ids were present".to_owned()
                } else if done < mids.len() && last.is_none() {
                    "the host page's last row has no id for continuation".to_owned()
                } else {
                    previous = last;
                    continue;
                }
            }
            Err(error) => format!("the host refused or failed the page: {error}"),
        };
        pages.fallback(session, &reason);
        out.extend(read_messages(client, session, &mids[done..]).await?);
        break;
    }
    Ok(out)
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
    fn recovery_messages(&self, mids: &[&str]) -> Result<HashMap<String, Value>, String> {
        let database = crate::opencode2::stored_media::database(&self.server);
        let reader = crate::host_db::open_readonly(&database).map_err(|error| error.to_string())?;
        reader.read(|connection| {
            use rusqlite::OptionalExtension;
            let mut found = HashMap::new();
            for mid in mids {
                let row:Option<(String,String,bool)> = connection.query_row(
                    "SELECT m.type,m.data,EXISTS(SELECT 1 FROM session_part p WHERE p.session_id=m.session_id AND p.message_id=m.id) FROM session_message m WHERE m.session_id=?1 AND m.id=?2",
                    rusqlite::params![self.session,mid],|row|Ok((row.get(0)?,row.get(1)?,row.get(2)?))).optional()?;
                let Some((kind,data,has_parts)) = row else { continue };
                // Only self-contained rows can be decoded without the server's part
                // hydration. Refuse the entire read rather than return a truncated
                // assistant reply or omit a tool result, image or attachment.
                if has_parts { return Err(std::io::Error::other("the recovering message requires native part hydration").into()); }
                let mut message:Value = serde_json::from_str(&data)?;
                if !message.is_object() || message.get("id").is_some() || message.get("type").is_some() {
                    return Err(std::io::Error::other("the recovering message has an unsupported native shape").into());
                }
                message["id"] = serde_json::json!(mid); message["type"] = serde_json::json!(kind);
                found.insert((*mid).to_owned(),message);
            }
            Ok(found)
        }).map_err(|error|error.to_string())
    }
    fn requires_live_host(&self) -> bool {
        true
    }
    fn profile(&self) -> &'static str {
        crate::compaction::OPENCODE2_SERIALIZER_PROFILE
    }

    fn messages(&self, mids: &[&str]) -> Result<HashMap<String, Value>, String> {
        if mids.is_empty() {
            return Ok(HashMap::new());
        }
        let worker = crate::opencode2::worker_host(&self.server);
        // The synchronous store API cannot await startup or run-ending recovery.
        // Retain the published attachment for the actual read if it is available.
        let activity = worker.as_ref().and_then(|host| host.content_activity());
        let client = self.client()?;
        let mids: Vec<String> = mids.iter().map(|mid| (*mid).to_owned()).collect();
        let session = self.session.clone();
        let (sent, received) = std::sync::mpsc::channel();
        reader_runtime()?.spawn(async move {
            let _activity = activity;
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
        let prepared = self.prepare_read(!mids.is_empty());
        let session = self.session.clone();
        Box::pin(async move {
            let Some(client) = prepared.await? else {
                return Ok(HashMap::new());
            };
            reader_runtime()?
                .spawn(async move { read_messages(&client, &session, &mids).await })
                .await
                .map_err(|_| "harness store unreadable: the read stopped".to_owned())?
        })
    }

    fn messages_run_later(
        &self,
        mids: Vec<String>,
        previous: Option<String>,
        full_pages: bool,
    ) -> futures_util::future::BoxFuture<'static, Result<HashMap<String, Value>, String>> {
        let prepared = self.prepare_read(!mids.is_empty());
        let session = self.session.clone();
        let pages = self.pages.clone();
        Box::pin(async move {
            let Some(client) = prepared.await? else {
                return Ok(HashMap::new());
            };
            reader_runtime()?
                .spawn(async move {
                    read_message_run(&client, &session, &mids, previous, &pages, full_pages).await
                })
                .await
                .map_err(|_| "harness store unreadable: the read stopped".to_owned())?
        })
    }
}

impl Opencode2 {
    fn prepare_read(
        &self,
        needed: bool,
    ) -> impl std::future::Future<Output = Result<Option<crate::opencode2::CallClient>, String>>
           + Send
           + 'static {
        let worker = needed
            .then(|| crate::opencode2::worker_host(&self.server))
            .flatten();
        let direct = (needed && worker.is_none())
            .then(|| self.client())
            .transpose();
        async move {
            match worker {
                Some(worker) => worker.content_client().await.map(Some),
                None => direct.map(|client| {
                    client.map(|client| crate::opencode2::CallClient::new(client, None))
                }),
            }
        }
    }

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
/// The client is replaced when the way to the server changes (a new holder or a new
/// attachment after a restart).
fn shared_client(
    server: &str,
    endpoint: crate::opencode2::Reach,
) -> Result<Arc<thalamus_harness_opencode::v2::Client>, String> {
    type Shared = HashMap<String, (String, Arc<thalamus_harness_opencode::v2::Client>)>;
    static CLIENTS: OnceLock<Mutex<Shared>> = OnceLock::new();
    let address = match &endpoint {
        crate::opencode2::Reach::Held(held) => {
            format!("{}#{}#{:?}", held.base_url, held.token, held.generation)
        }
        #[cfg(test)]
        crate::opencode2::Reach::Direct(direct) => {
            format!("{}#{}", direct.base_url, direct.password)
        }
    };
    let mut clients = CLIENTS
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    match clients.get(server) {
        Some((known, client)) if *known == address => Ok(client.clone()),
        _ => {
            let client = Arc::new(endpoint.client().map_err(|error| error.to_string())?);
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
        self.read_within(after, KEPT_WINDOWS_HEAP_BYTES)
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
            // Served as the runner stored it: without the module's command mark, which
            // goes before any edit applies (`window_ingest::pi_served`).
            let mut entry = found.entry;
            super::entry_codec::pi_delivery::unmark_entry(&mut entry);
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
    fn read_within(&self, after: Option<&str>, total: usize) -> Result<Option<Vec<Row>>, String> {
        use cortexkit_role_llm_runner::serializer_profile::{pi_served_body, PiEdit};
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
                .served_after(after, serve)
                .map_err(|error| match error {
                    thalamus_harness_pi::content::Error::Served(reason) => reason,
                    error => format!("harness store unreadable: {error}"),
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
    #[test]
    fn recovering_opencode2_reads_self_contained_rows_without_http_or_database_writes() {
        use super::{HarnessContent, Opencode2};
        let directory = tempfile::tempdir().unwrap();
        let database = crate::opencode2::stored_media::database(directory.path().to_str().unwrap());
        std::fs::create_dir_all(database.parent().unwrap()).unwrap();
        let connection = rusqlite::Connection::open(&database).unwrap();
        connection.execute_batch("CREATE TABLE session_message(id TEXT PRIMARY KEY,session_id TEXT,type TEXT,data TEXT); CREATE TABLE session_part(message_id TEXT,session_id TEXT,ordinal INTEGER,data TEXT); INSERT INTO session_message VALUES('user','native','user','{\"text\":\"kept offline\",\"time\":{\"created\":17}}'); INSERT INTO session_message VALUES('tool','native','assistant','{\"content\":[]}'); INSERT INTO session_part VALUES('tool','native',0,'{\"type\":\"tool\"}');").unwrap();
        drop(connection);
        let before = std::fs::read(&database).unwrap();
        let reader = Opencode2 {
            session: "native".into(),
            server: directory.path().to_str().unwrap().into(),
            pages: Arc::default(),
        };
        let found = reader.recovery_messages(&["user"]).unwrap();
        assert_eq!(
            found["user"],
            serde_json::json!({"id":"user","type":"user","text":"kept offline","time":{"created":17}})
        );
        assert!(
            reader.recovery_messages(&["user", "tool"]).is_err(),
            "a page requiring native part hydration must refuse, not omit parts"
        );
        assert_eq!(std::fs::read(&database).unwrap(), before);
        assert!(!database.with_extension("db-wal").exists());
        assert!(!database.with_extension("db-shm").exists());
    }
    use super::*;

    #[tokio::test]
    async fn host_unreachable_body_read_error_keeps_the_holders_reason() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let reason = "Cannot assign requested address (os error 49)";
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.windows(4).any(|bytes| bytes == b"\r\n\r\n") {
                let mut chunk = [0; 512];
                let read = socket.read(&mut chunk).await.unwrap();
                assert_ne!(read, 0);
                request.extend_from_slice(&chunk[..read]);
            }
            let body =
                serde_json::json!({"error":"host_unreachable", "message":reason}).to_string();
            let reply = format!("HTTP/1.1 502 Bad Gateway\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len());
            socket.write_all(reply.as_bytes()).await.unwrap();
        });
        let client = thalamus_harness_opencode::v2::Client::through_holder(
            thalamus_harness_opencode::http::HolderEndpoint {
                base_url: format!("http://{address}"),
                token: "fixture".into(),
                generation: Some(1),
            },
        )
        .unwrap();
        let error = super::read_messages(&client, "session", &["message".into()])
            .await
            .unwrap_err();
        assert_eq!(
            error,
            format!(
                "harness store unreadable: OpenCode client: not sent: host_unreachable: {reason}"
            )
        );
        server.await.unwrap();
    }

    #[test]
    fn number_fill_cursor_matches_opencode_2_2_3_bytes() {
        assert_eq!(
            number_fill_cursor("msg_19e7044883f000rge0SD00000063"),
            "eyJpZCI6Im1zZ18xOWU3MDQ0ODgzZjAwMHJnZTBTRDAwMDAwMDYzIiwib3JkZXIiOiJhc2MiLCJkaXJlY3Rpb24iOiJuZXh0In0"
        );
    }

    /// A read of many messages from the OpenCode 2 server reuses a few connections
    /// instead of opening one per message.
    #[tokio::test]
    async fn an_opencode2_read_reuses_a_few_connections() {
        let accepted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let port = counting_server(accepted.clone()).await;
        let client = thalamus_harness_opencode::v2::Client::new(
            thalamus_harness_opencode::http::ServerEndpoint {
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
        let endpoint = || thalamus_harness_opencode::http::ServerEndpoint {
            base_url: format!("http://127.0.0.1:{port}/"),
            password: "secret".into(),
        };
        let mids: Vec<String> = (0..16).map(|n| format!("msg_{n}")).collect();
        let server = format!("shared-reads-{port}");
        for _ in 0..2 {
            let client =
                shared_client(&server, crate::opencode2::Reach::Direct(endpoint())).unwrap();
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
            let now = served_message(profile, true, &reply).unwrap();
            assert_eq!(before.pointer(at).unwrap(), "Done . The file  holds it");
            assert_eq!(now.pointer(at).unwrap(), "Done. The file holds it");
            assert_eq!(
                served_with_seal(profile, true, &reply, &entry_digest(&before)).unwrap(),
                Some((before.clone(), Sealed::Earlier { retexted: true })),
                "{profile}"
            );
            assert_eq!(
                served_with_seal(profile, true, &reply, &entry_digest(&now)).unwrap(),
                Some((now.clone(), Sealed::Current)),
                "{profile}"
            );
            // Taken in before replies were cleaned at all: an earlier form too. Readers
            // were shown the earlier rule's text for it, so that stays the text served.
            let uncleaned = served_message(profile, false, &reply).unwrap();
            assert_eq!(
                served_with_seal(profile, true, &reply, &entry_digest(&uncleaned)).unwrap(),
                Some((before.clone(), Sealed::Earlier { retexted: true })),
                "{profile}"
            );
            assert_eq!(
                served_with_seal(profile, false, &reply, &entry_digest(&before)).unwrap(),
                None,
                "{profile}"
            );
        }
        // A reply the two rules clean alike was never served in another text.
        let plain = json!({"id": "a2", "type": "assistant", "time": {"created": 1},
            "content": text(&format!("{sign}7{sign} ok"))});
        let uncleaned = served_message("opencode-v2", false, &plain).unwrap();
        assert_eq!(
            served_with_seal("opencode-v2", true, &plain, &entry_digest(&uncleaned))
                .unwrap()
                .map(|(_, sealed)| sealed),
            Some(Sealed::Earlier { retexted: false })
        );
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
        let reader = ContentSources::default()
            .reader("ref", &locator, 0)
            .unwrap();
        assert_eq!(reader.profile(), "pi");
        let found = reader.messages(&["u", "a", "absent"]).unwrap();
        assert_eq!(found["a"], reply, "an unedited entry is served as stored");
        let mut edited = user;
        edited["message"]["content"] = json!([{"type":"text","text":"edited"}]);
        assert_eq!(found["u"], edited);
        assert!(!found.contains_key("absent"));
    }
}

/// A Pi session's window read from a reader that keeps its served rows is the window a
/// fresh reader serves, byte for byte, through appends, edits, a fork, a rewritten file
/// and the memory budget dropping the rows.
#[cfg(test)]
mod pi_kept_tests {
    use super::*;
    use std::io::Write;

    const SESSION: &str = "pi-kept";

    /// The journal's header, `version` as Pi writes it.
    fn header(version: u64) -> Value {
        json!({"type": "session", "version": version, "id": SESSION,
            "timestamp": "2026-11-06T10:00:00.000Z", "cwd": "/project"})
    }

    /// Entry `n` of a turn of four (a prompt, a tool call, its result and a reply) after
    /// `parent`, with `text` in it; every tenth is a model change, an entry Pi keeps for
    /// itself.
    fn entry(n: usize, parent: Option<&str>, text: &str) -> Value {
        let id = format!("e{n}");
        let at = format!("2026-11-06T10:{:02}:{:02}.000Z", n / 60 % 60, n % 60);
        if n % 10 == 9 {
            return json!({"type": "model_change", "id": id, "parentId": parent, "timestamp": at,
                "provider": "test", "modelId": format!("model-{n}")});
        }
        let message = match n % 4 {
            0 => json!({"role": "user", "content": format!("prompt {n} {text}"), "timestamp": 1}),
            1 => {
                json!({"role": "assistant", "content": [{"type": "toolCall", "id": format!("call{n}"),
                "name": "read", "arguments": {"path": format!("f{n}")}}], "stopReason": "toolUse",
                "provider": "test", "model": "pi-model", "timestamp": 2,
                "usage": {"input": 10, "output": 5, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 15}})
            }
            2 => {
                json!({"role": "toolResult", "toolCallId": format!("call{}", n - 1), "toolName": "read",
                "content": [{"type": "text", "text": format!("result {n} {text}")}], "isError": false,
                "timestamp": 3})
            }
            _ => {
                json!({"role": "assistant", "content": [{"type": "text", "text": format!("reply {n} {text}")}],
                "stopReason": "stop", "provider": "test", "model": "pi-model", "timestamp": 4,
                "usage": {"input": 10, "output": 5, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 15}})
            }
        };
        json!({"type": "message", "id": id, "parentId": parent, "timestamp": at, "message": message})
    }

    /// An edit of entry `target` after `parent`: its content replaced, or removed.
    fn edit(id: &str, parent: &str, target: &str, replacement: Option<&str>) -> Value {
        json!({"type": "context_edit", "id": id, "parentId": parent, "targetId": target,
            "timestamp": "2026-11-06T11:00:00.000Z",
            "replacement": replacement.map(|text| json!({"content": [{"type": "text", "text": text}]}))})
    }

    /// The journal: its lines, written whole or appended.
    struct Journal {
        file: std::path::PathBuf,
        lines: Vec<Value>,
    }

    impl Journal {
        fn write(&self) {
            let mut out = std::fs::File::create(&self.file).unwrap();
            for line in &self.lines {
                writeln!(out, "{line}").unwrap();
            }
        }

        fn append(&mut self, lines: Vec<Value>) {
            let mut out = std::fs::OpenOptions::new()
                .append(true)
                .open(&self.file)
                .unwrap();
            for line in lines {
                writeln!(out, "{line}").unwrap();
                self.lines.push(line);
            }
        }

        /// Append `count` entries from `from` on, after `parent`; answers the newest id.
        fn turns(&mut self, from: usize, count: usize, mut parent: String) -> String {
            let mut lines = Vec::new();
            for n in from..from + count {
                lines.push(entry(n, Some(&parent), "x"));
                parent = format!("e{n}");
            }
            self.append(lines);
            parent
        }
    }

    /// Each row's JSON.
    fn bytes(rows: &[Row]) -> Vec<String> {
        rows.iter().map(|row| row.to_string()).collect()
    }

    #[test]
    fn a_pi_window_from_kept_rows_is_the_window_read_afresh() {
        let dir = tempfile::tempdir().unwrap();
        let mut journal = Journal {
            file: dir.path().join("session.jsonl"),
            lines: vec![header(3)],
        };
        journal.write();
        let mut leaf = journal.turns(0, 60, "root".into());
        // The first entry has no parent.
        journal.lines[1]["parentId"] = Value::Null;
        journal.write();
        let file = journal.file.clone();
        let kept = pi_reader(&file, SESSION);
        let mut previous: Vec<Row> = Vec::new();
        // The window after `cut` from the reader that keeps its rows, checked against a
        // fresh reader's. Answers how many rows the kept read handed back as the same
        // shared rows the read before it did.
        let mut check = |cut: &str, label: &str| -> usize {
            let rows = kept
                .read_within(Some(cut), KEPT_WINDOWS_HEAP_BYTES)
                .unwrap()
                .unwrap_or_else(|| panic!("{label}: the cut is off the path"));
            let fresh = pi_reader(&file, SESSION)
                .read_within(Some(cut), KEPT_WINDOWS_HEAP_BYTES)
                .unwrap()
                .unwrap();
            assert_eq!(bytes(&rows), bytes(&fresh), "{label}: the windows differ");
            let shared = rows
                .iter()
                .filter(|row| previous.iter().any(|before| Row::ptr_eq(before, row)))
                .count();
            previous = rows;
            shared
        };
        assert_eq!(check("e10", "the first read"), 0);
        // New entries: everything read before is handed back as it was.
        leaf = journal.turns(60, 8, leaf);
        assert_eq!(
            check("e10", "appended"),
            49,
            "rows read before were served again"
        );
        // Pi edits an entry inside the window, then removes another: only they change.
        journal.append(vec![edit("x1", &leaf, "e20", Some("edited"))]);
        assert_eq!(check("e10", "an entry edited"), 56);
        journal.append(vec![edit("x2", "x1", "e22", None)]);
        assert_eq!(check("e10", "an entry removed"), 57);
        // The provider's cut moves on.
        assert_eq!(check("e30", "a later cut"), 39);
        // A fork: the next entry continues from an earlier one, and Pi goes on there.
        journal.append(vec![entry(100, Some("e40"), "forked")]);
        journal.turns(101, 3, "e100".into());
        assert_eq!(check("e30", "a fork"), 0, "rows were kept across a fork");
        // Pi rewrites the file shorter, an entry inside the window with other text: the
        // entry starts where it did, so only a copy dropped with the file can tell.
        journal.lines.truncate(46);
        journal.lines[36] = entry(35, Some("e34"), "y");
        journal.write();
        assert_eq!(
            check("e30", "a shortened file"),
            0,
            "rows were kept across a shorter file"
        );
        // Pi writes the file anew under a header of a later version.
        journal.lines[0] = header(4);
        journal.lines[37] = entry(36, Some("e35"), "z");
        journal
            .lines
            .extend((45..51).map(|n| entry(n, Some(&format!("e{}", n - 1)), "x")));
        journal.write();
        assert_eq!(
            check("e30", "a replaced file"),
            0,
            "rows were kept across a new file"
        );
        assert!(check("e30", "read again") > 0);
        // The budget can't hold the rows: they are dropped, and served afresh next time.
        kept.read_within(Some("e30"), 0).unwrap();
        assert_eq!(check("e30", "after the budget dropped them"), 0);
        // Another reader's read pushes this one's rows out, the one read longest ago.
        let other = pi_reader(&file, SESSION);
        let heap = kept.journal.lock().unwrap().served_heap();
        assert!(heap > 0);
        other.read_within(Some("e40"), heap).unwrap();
        assert_eq!(kept.journal.lock().unwrap().served_heap(), 0);
        assert_eq!(check("e30", "after another reader's read"), 0);
    }
}
