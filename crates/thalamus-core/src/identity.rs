//! Wire-request → compaction identity extraction.
//!
//! The compaction session KEY is the wire `X-Claude-Code-Session-Id` header.
//! Verified against Claude Code live: it is restart-stable (identical across a
//! fresh session, `claude -c`, and `claude --resume <id>`) and equals the name of
//! Claude Code's transcript JSONL file, so it identifies one conversation for its
//! whole life.
//!
//! `project_root` (the working directory) is only the SCOPE component — the
//! project a conversation belongs to — NOT the per-conversation key. Keying on
//! project_root alone would collide two Claude Code windows open on the same repo
//! (same directory, different conversations) onto one compaction state.
//!
//! The extracted `{session_id, project_root}` becomes the identity the proxy
//! stamps when it opens its downstream route to the compaction transform: the
//! session-id is the store key (aligned 1:1 with a conversation), the
//! project_root is the scope.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;
use tokio::sync::watch;

/// The header Claude Code stamps on every request in a conversation. Stable
/// across resume; equals the transcript filename.
pub const SESSION_ID_HEADER: &str = "x-claude-code-session-id";

/// The header Claude Code stamps on a SUBAGENT's requests (Task-tool conversations
/// that run inside the parent's process). It is ABSENT on the parent's own turns,
/// PRESENT and stable per subagent, and DISTINCT across concurrent subagents —
/// verified on CC 2.1.187 wire captures. Because a subagent shares the parent's
/// `session_id` verbatim, this is the ONLY wire signal that separates a subagent's
/// conversation from the parent's, so it is the second component of the compaction
/// key (see `RequestIdentity::agent_id`).
pub const AGENT_ID_HEADER: &str = "x-claude-code-agent-id";

/// The per-launch instance-token header. The CC launch wrapper mints a UUID and
/// attaches it to every request via `ANTHROPIC_CUSTOM_HEADERS`; the proxy reads it to
/// key the instance→conversation map that backs `session.resolve`, and STRIPS it
/// before forwarding upstream (it is proxy-internal transport metadata, never sent to
/// the provider). The value is treated as OPAQUE — validated only for store-key
/// safety, never parsed as a UUID (so the wrapper's minting scheme can change freely).
pub const INSTANCE_TOKEN_HEADER: &str = "x-ck-instance";

/// The harness label stamped into BindIdentity for CC traffic.
pub const HARNESS_CLAUDE_CODE: &str = "claude-code";

/// The header Codex stamps on every model request of one thread. Codex 0.144.0 sends
/// the 36-character thread UUID here, the same value as `thread-id`,
/// `x-client-request-id` and the body's `prompt_cache_key`, so it identifies one Codex
/// conversation for its whole life the way [`SESSION_ID_HEADER`] does for Claude Code.
pub const CODEX_SESSION_ID_HEADER: &str = "session-id";

/// The header Codex stamps with its thread id. It must equal [`CODEX_SESSION_ID_HEADER`]
/// on every request; a disagreement means the request cannot be keyed safely.
pub const CODEX_THREAD_ID_HEADER: &str = "thread-id";

/// The harness label for Codex traffic.
pub const HARNESS_CODEX: &str = "codex";

/// The longest Codex session id the gateway accepts. Codex sends 36 characters. A
/// longer value is refused, never shortened: shortening would make the gateway, not
/// Codex, the author of the cache identity the ChatGPT backend sees.
pub const MAX_CODEX_SESSION_ID_LEN: usize = 64;

/// Why a Codex session id was not accepted. The two cases get different refusal
/// reasons: an overlong id is a request-shape refusal, a malformed one an identity
/// mismatch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CodexSessionIdError {
    /// Empty, or carries a character outside `[A-Za-z0-9._-]`.
    Malformed,
    /// Longer than [`MAX_CODEX_SESSION_ID_LEN`].
    Overlong,
}

/// Validate one Codex session or thread id exactly as received: no trimming, no
/// shortening. This is the only place the 64-character bound is enforced, so thread
/// binding and request classification cannot disagree about it.
pub fn validate_codex_session_id(value: &str) -> Result<&str, CodexSessionIdError> {
    if value.len() > MAX_CODEX_SESSION_ID_LEN {
        return Err(CodexSessionIdError::Overlong);
    }
    if !is_valid_session_id(value) {
        return Err(CodexSessionIdError::Malformed);
    }
    Ok(value)
}

/// Which conversation a request belongs to under one shared `session_id`. CC
/// subagents (Task tool) run inside the parent's process and reuse the parent's
/// `session_id`, so this is what keeps a subagent's compaction state from
/// colliding with the parent's.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AgentClass {
    /// A parent (top-level) conversation turn — no subagent marker. Keys to the
    /// parent lineage (the bare `session_id` component).
    Parent,
    /// A subagent conversation turn, keyed by its (validated hex) agent id.
    Subagent(String),
    /// A subagent-MARKED turn whose agent id is missing or malformed — the request
    /// claims to be a subagent (`cc_is_subagent`) but we cannot trust its key. It
    /// must NEVER key onto the parent, so compaction is DISABLED for it (forward
    /// raw). This fail-safe holds the never-misattribute invariant even if a future
    /// CC changes the header contract.
    Untrusted,
}

impl AgentClass {
    /// The agent-id key component, present only for a trusted subagent.
    pub fn agent_id(&self) -> Option<&str> {
        match self {
            AgentClass::Subagent(id) => Some(id),
            AgentClass::Parent | AgentClass::Untrusted => None,
        }
    }

    /// Whether this class permits compaction. `Untrusted` fails safe to raw.
    pub fn is_compactable(&self) -> bool {
        !matches!(self, AgentClass::Untrusted)
    }
}

/// The string that names one Claude Code conversation to the modules that work per
/// conversation: Claude Code's session id for the head conversation, and
/// `<session_id>/<agent_id>` for a subagent. A subagent shares the head's session id, so
/// the agent id is what keeps the two apart. Neither part changes when a lineage is
/// cleared or a new epoch starts, so the string is stable for the conversation's life.
///
/// This is the ONLY place the string is built. `session.resolve` answers a tool call with
/// it, and the gateway's asynchronous compaction lane uses the same string as the session
/// it sets up with Magic Context. A tool call routed to one string while the compaction
/// state lives under another would act on the wrong conversation, so both sides must call
/// this function rather than format the string themselves.
///
/// `None` for an [`AgentClass::Untrusted`] request: a turn that claims to be a subagent
/// without a usable agent id cannot be named, and naming it as the head would hand the
/// head's conversation to the subagent's tool calls.
pub fn conversation_session(session_id: &str, agent: &AgentClass) -> Option<String> {
    match agent {
        AgentClass::Parent => Some(session_id.to_string()),
        AgentClass::Subagent(agent_id) => Some(format!("{session_id}/{agent_id}")),
        AgentClass::Untrusted => None,
    }
}

/// The compaction identity extracted from a gateway request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestIdentity {
    /// The wire session-id — shared by a parent conversation and ALL its subagents,
    /// so it is only the first component of the compaction key, never the key alone.
    pub session_id: String,
    /// Which conversation (parent vs a specific subagent) this turn belongs to. The
    /// second component of the compaction key; see [`AgentClass`].
    pub agent: AgentClass,
    /// The project root (working directory) — the SCOPE component. See [`ProjectScope`]
    /// for what each state means and why a root that could not be resolved is kept apart
    /// from a request that carried no directive at all.
    ///
    /// [`extract_identity`] fills [`ProjectScope::Root`] with the directive's lexical
    /// spelling; the request path replaces it with the daemon's canonical spelling, or
    /// with [`ProjectScope::Unresolved`], through
    /// [`RequestIdentity::canonicalize_project_root`] before anything keys on it.
    pub project_root: ProjectScope,
}

/// What a request says about the project it belongs to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProjectScope {
    /// The system prompt carried no working-directory directive, or carried directives
    /// that disagree. A title-generation sub-request looks like this; it is not a
    /// conversation turn and is forwarded as it came.
    Absent,
    /// The directive's root. Out of [`extract_identity`] it is the directive's lexical
    /// spelling; after [`RequestIdentity::canonicalize_project_root`] it is the daemon's
    /// canonical spelling, the one every Magic Context bind carries.
    Root(String),
    /// The request carried a directive, so it is a real conversation turn, but its root
    /// could not be turned into the daemon's spelling. A gateway that manages context
    /// refuses such a turn rather than forwarding it unmanaged: it is NOT the same as
    /// [`ProjectScope::Absent`], and reading it as a title request would send a
    /// conversation to the provider without its context management.
    Unresolved(UnresolvedRoot),
}

impl ProjectScope {
    /// The root, when there is one to key on. `None` for both [`ProjectScope::Absent`]
    /// and [`ProjectScope::Unresolved`], so a caller deciding whether to forward a
    /// request raw must match on the scope instead of testing this for `None`.
    pub fn root(&self) -> Option<&str> {
        match self {
            Self::Root(root) => Some(root),
            Self::Absent | Self::Unresolved(_) => None,
        }
    }
}

/// Why a directive's root could not be canonicalized.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnresolvedRoot {
    /// The filesystem did not answer within the deadline, or so many earlier
    /// resolutions are still waiting on it that no new one was started. Usually
    /// transient: the resolution keeps running and fills the cache for a retry.
    Stalled,
    /// The filesystem answered, but the path has no canonical form: a permission error,
    /// a symlink loop, a missing `..` tail, or a result that is not UTF-8.
    Unresolvable,
}

impl UnresolvedRoot {
    /// The reason as it appears in logs, the failure record and the refusal message.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Stalled => "stalled",
            Self::Unresolvable => "unresolvable",
        }
    }
}

/// The maximum accepted session-id length. Claude Code's id is a 36-char UUID; the
/// bound is generous headroom while still rejecting an unbounded value that would be
/// used verbatim as a store key.
const MAX_SESSION_ID_LEN: usize = 128;

/// Extract the session-id from request headers. Header names are matched
/// case-insensitively (hyper lowercases, but callers may pass raw pairs).
///
/// The value becomes a durable MID/lineage key, so it is validated, not trusted: a
/// well-formed id is a bounded run of `[A-Za-z0-9._-]` (covers CC's UUID and any
/// reasonable id). A value that is empty, over [`MAX_SESSION_ID_LEN`], or carries
/// other characters is rejected (`None`) rather than used as a key — an unvalidated
/// id from a crafted local request could otherwise poison another session's stored
/// state or inject unexpected bytes into a store key.
pub fn session_id_from_headers<'a, I>(headers: I) -> Option<String>
where
    I: IntoIterator<Item = (&'a str, &'a str)>,
{
    for (name, value) in headers {
        if name.eq_ignore_ascii_case(SESSION_ID_HEADER) {
            let trimmed = value.trim();
            if is_valid_session_id(trimmed) {
                return Some(trimmed.to_string());
            }
        }
    }
    None
}

/// A session-id is a non-empty, length-bounded run of unreserved id characters
/// (`[A-Za-z0-9._-]`). This is what CC sends (a UUID) and it keeps a crafted value
/// from injecting arbitrary bytes into a store key.
fn is_valid_session_id(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= MAX_SESSION_ID_LEN
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

/// Extract the subagent id from request headers, validated as lowercase hex.
///
/// A subagent id becomes part of the compaction store key, so it is validated
/// exactly like the session-id (bounded, safe charset) — and specifically as HEX,
/// which is what CC sends (verified: 17-char lowercase hex on CC 2.1.187). The hex
/// constraint also guarantees the id cannot contain the key delimiter (`U+241F`),
/// closing delimiter-injection into the composite key. A present-but-malformed id
/// returns `None`, which the caller treats as an anomaly (a `cc_is_subagent` request
/// whose id we cannot trust): it must NOT mint onto the parent's key, so the caller
/// fails that request's compaction safe rather than mis-attributing it.
fn agent_id_from_headers<'a, I>(headers: I) -> Option<String>
where
    I: IntoIterator<Item = (&'a str, &'a str)>,
{
    for (name, value) in headers {
        if name.eq_ignore_ascii_case(AGENT_ID_HEADER) {
            let trimmed = value.trim();
            if is_valid_agent_id(trimmed) {
                return Some(trimmed.to_string());
            }
            // Present but malformed → return None; the header was there (this IS a
            // subagent turn) but its id is untrustworthy. The caller must not key it
            // onto the parent.
            return None;
        }
    }
    None
}

/// An agent-id is a non-empty, length-bounded run of ASCII hex. Validation is
/// case-insensitive because the value flows into keys verbatim, so this check must
/// not silently rewrite the caller's bytes. Hex still structurally excludes the
/// composite-key delimiter.
fn is_valid_agent_id(s: &str) -> bool {
    !s.is_empty() && s.len() <= MAX_SESSION_ID_LEN && s.bytes().all(|b| b.is_ascii_hexdigit())
}

/// Validate one opaque wrapper instance token outside an HTTP header context.
pub fn is_valid_instance_token(value: &str) -> bool {
    is_valid_session_id(value)
}

/// Extract the per-launch instance token, and only when EXACTLY ONE header carries it.
///
/// The token is validated as an OPAQUE key: non-empty, length-bounded, and the same safe
/// charset as a session-id (`[A-Za-z0-9._-]`). It is deliberately not parsed as a UUID, so
/// the wrapper's minting scheme stays decoupled from this validator. A malformed value
/// returns `None` and the request is simply not instance-tracked.
///
/// DUPLICATES REFUSE RATHER THAN RESOLVE. This token selects which conversation a later
/// `session.resolve` answers with, so taking the first of several would let whoever supplies
/// the second header choose the scope a caller is handed. There is no correct winner between
/// two claims of identity, and refusing costs only the tracking of one request.
pub fn exact_instance_token_from_headers<'a, I>(headers: I) -> Option<String>
where
    I: IntoIterator<Item = (&'a str, &'a str)>,
{
    let mut values = headers
        .into_iter()
        .filter(|(name, _)| name.eq_ignore_ascii_case(INSTANCE_TOKEN_HEADER));
    let (_, value) = values.next()?;
    if values.next().is_some() {
        return None;
    }
    let value = value.trim();
    is_valid_instance_token(value).then(|| value.to_string())
}

/// Extract the project root from Claude Code's native system surfaces.
///
/// Older requests carry the directory in the top-level `system` string or text
/// blocks. Newer requests can instead carry it in a `role=system` message at any
/// position in `messages`. User, assistant, and tool-result content is never
/// searched: quoted prompt text must not be able to choose an identity scope.
///
/// Every native directive must agree. A missing directive or conflicting roots
/// yields `None`; choosing whichever historical system block happened to appear
/// first could route one conversation into another project's state.
pub fn project_root_from_system(body: &serde_json::Value) -> Option<String> {
    let flavor = if cfg!(windows) {
        PathFlavor::Windows
    } else {
        PathFlavor::Unix
    };
    project_root_from_system_with_flavor(body, flavor)
}

#[derive(Clone, Copy)]
enum PathFlavor {
    Unix,
    Windows,
}

/// Check one directive's path and give it a spelling to compare against the request's
/// other directives, without touching the filesystem, so a body whose directives
/// disagree is refused before any IO. Only the drive letter and separators are
/// normalized on Windows.
///
/// This spelling is not the session's identity. [`canonical_project_root`] turns the
/// agreed root into the daemon's canonical spelling, and only that spelling reaches the
/// store, `session_ref`, tags, notices and Setup binds.
///
/// The gateway used to keep this lexical spelling as the identity, on the reasoning that
/// resolving symlinks could conflate distinct project scopes. That distinction no longer
/// holds anywhere it matters: the daemon resolves the project root of every bind through
/// realpath, so Magic Context already sees one root for every spelling of a directory. A
/// gateway that kept the spellings apart stored a session under a root no bind can name
/// (on macOS, `/var/...` against the daemon's `/private/var/...`), which split the session
/// from its Magic Context state.
fn project_root_key(path: &str, flavor: PathFlavor) -> Option<String> {
    match flavor {
        PathFlavor::Unix => path.starts_with('/').then(|| path.to_owned()),
        PathFlavor::Windows => {
            let mut key = path.replace('\\', "/");
            let drive_offset = if key.starts_with("//?/") { 4 } else { 0 };
            let bytes = &key.as_bytes()[drive_offset..];
            if bytes.len() >= 3
                && bytes[0].is_ascii_alphabetic()
                && bytes[1] == b':'
                && bytes[2] == b'/'
            {
                let drive_letter = key[drive_offset..drive_offset + 1].to_ascii_uppercase();
                key.replace_range(drive_offset..drive_offset + 1, &drive_letter);
                return Some(key);
            }
            let mut components = key
                .strip_prefix("//?/UNC/")
                .or_else(|| key.strip_prefix("//"))?
                .split('/');
            let server = components.next()?;
            let share = components.next()?;
            // A UNC root needs both a server and a share. Reject non-file device
            // names (//./...) and extended forms not recognized above, rather
            // than assigning them an ordinary project identity.
            if server.is_empty() || matches!(server, "." | "?") || share.is_empty() {
                return None;
            }
            Some(key)
        }
    }
}

/// The project root exactly as the subconscious daemon spells it on every bind.
///
/// The daemon canonicalizes a bind's `project_root` with
/// `cortexkit_paths::ProjectRootId::from_path_allowing_missing` (subconscious
/// `crates/subc-daemon/src/control.rs`, the bind handler): realpath on the longest
/// existing ancestor, with the missing tail re-appended. Calling that same published
/// function, rather than a copy of its rule, keeps the gateway's key byte-identical to the
/// root Magic Context binds with, including macOS's `/private/var` for `/var`.
///
/// This is the only place the gateway turns a working-directory directive into a stored
/// root. Everything keyed by project (the step ledger, `session_ref`, tags, notices, Setup
/// binds and the runner read surface) inherits its spelling from here.
///
/// `None` when the path cannot be resolved (a permission error, a symlink loop, a missing
/// `..` tail) or the result is not UTF-8. The daemon's identical call fails on such a root
/// too, so there is no spelling both sides could share. The request becomes
/// [`ProjectScope::Unresolved`] rather than being keyed under a root no bind can reach,
/// and a gateway that manages context refuses it.
///
/// This touches the filesystem. The request path reaches it only through
/// [`ProjectRootCanonicalizer`], which caches it and runs it off the async workers.
pub fn canonical_project_root(root: &str) -> Option<String> {
    // The Windows comparison key uses forward slashes; hand the OS its native separator
    // so an extended-length prefix keeps its meaning.
    #[cfg(windows)]
    let root = &root.replace('/', "\\");
    let id = cortexkit_paths::ProjectRootId::from_path_allowing_missing(root).ok()?;
    id.as_path().to_str().map(str::to_owned)
}

/// How many resolved roots the shared canonicalizer remembers. A gateway serves a
/// handful of projects; the bound only stops a stream of distinct directives from
/// growing the cache without limit.
const CANONICAL_ROOT_CACHE_CAPACITY: usize = 256;

/// How long a request waits for a root's first resolution. Realpath answers in
/// microseconds on a healthy filesystem; past this the filesystem is treated as stalled
/// and the request is refused as [`UnresolvedRoot::Stalled`], while the resolution keeps
/// running and fills the cache for the client's retry.
const CANONICAL_ROOT_DEADLINE: Duration = Duration::from_secs(2);

type RootResolver = Arc<dyn Fn(&str) -> Option<String> + Send + Sync>;

/// The value a pending resolution publishes: `None` while it runs, then its result.
type PendingRoot = watch::Receiver<Option<Option<String>>>;

/// Caches [`canonical_project_root`] per directive string for the request path.
///
/// A request pays at most one realpath per new root, and later turns on the same root
/// pay none. The resolution runs on the blocking pool, never on an async worker, and a
/// request waits for it at most [`CANONICAL_ROOT_DEADLINE`], so a stalled filesystem
/// cannot hold a turn. Concurrent requests for a root still being resolved share the one
/// resolution. Failures are not cached, so a root that becomes readable is picked up on
/// the next request.
#[derive(Clone)]
pub struct ProjectRootCanonicalizer {
    inner: Arc<CanonicalizerInner>,
}

struct CanonicalizerInner {
    resolve: RootResolver,
    capacity: usize,
    deadline: Duration,
    slots: Mutex<HashMap<String, RootSlot>>,
}

enum RootSlot {
    Resolved(String),
    Pending(PendingRoot),
}

/// What a cache lookup found for one root.
enum Lookup {
    Cached(String),
    Wait(PendingRoot),
    /// Too many resolutions are already stalled; none was started.
    Saturated,
}

impl ProjectRootCanonicalizer {
    fn new(resolve: RootResolver, capacity: usize, deadline: Duration) -> Self {
        Self {
            inner: Arc::new(CanonicalizerInner {
                resolve,
                capacity,
                deadline,
                slots: Mutex::new(HashMap::new()),
            }),
        }
    }

    /// The canonicalizer the gateway's request path shares, over
    /// [`canonical_project_root`].
    pub fn shared() -> &'static Self {
        static SHARED: OnceLock<ProjectRootCanonicalizer> = OnceLock::new();
        SHARED.get_or_init(|| {
            // This crate's own request-path tests need a root that stalls and one that
            // fails, and the request path reaches only this shared instance.
            #[cfg(test)]
            let resolve: RootResolver = Arc::new(test_roots::resolve);
            #[cfg(not(test))]
            let resolve: RootResolver = Arc::new(canonical_project_root);
            Self::new(
                resolve,
                CANONICAL_ROOT_CACHE_CAPACITY,
                CANONICAL_ROOT_DEADLINE,
            )
        })
    }

    /// The canonical spelling of `root`, or why it has none in time.
    pub async fn resolve(&self, root: &str) -> Result<String, UnresolvedRoot> {
        let mut pending = match self.lookup_or_start(root) {
            Lookup::Cached(canonical) => return Ok(canonical),
            Lookup::Wait(pending) => pending,
            Lookup::Saturated => {
                tracing::warn!(target: "thalamus.identity",
                    "project root not canonicalized: too many resolutions in flight");
                return Err(UnresolvedRoot::Stalled);
            }
        };
        let waited = tokio::time::timeout(self.inner.deadline, pending.wait_for(Option::is_some))
            .await
            .map(|answer| answer.map(|result| result.clone().flatten()));
        match waited {
            Ok(Ok(Some(canonical))) => Ok(canonical),
            // `Ok(Err(_))` is a resolution that ended without answering (its blocking
            // task panicked); there is still no canonical spelling to offer.
            Ok(_) => {
                tracing::warn!(target: "thalamus.identity",
                    "project root not canonicalized: the path could not be resolved");
                Err(UnresolvedRoot::Unresolvable)
            }
            Err(_) => {
                tracing::warn!(target: "thalamus.identity",
                    "project root not canonicalized: the filesystem did not answer in time");
                Err(UnresolvedRoot::Stalled)
            }
        }
    }

    fn lookup_or_start(&self, root: &str) -> Lookup {
        let mut slots = self
            .inner
            .slots
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        match slots.get(root) {
            Some(RootSlot::Resolved(canonical)) => return Lookup::Cached(canonical.clone()),
            // A closed channel means the resolution died without answering; start a
            // fresh one rather than failing every later request on that root.
            Some(RootSlot::Pending(pending)) if pending.has_changed().is_ok() => {
                return Lookup::Wait(pending.clone());
            }
            _ => {}
        }
        slots.remove(root);
        if slots.len() >= self.inner.capacity {
            let evict = slots
                .iter()
                .find(|(_, slot)| matches!(slot, RootSlot::Resolved(_)))
                .map(|(key, _)| key.clone());
            // Every slot is a resolution still in flight, so the filesystem is stalled on
            // that many roots. Starting another would only park one more blocking thread.
            let Some(evict) = evict else {
                return Lookup::Saturated;
            };
            slots.remove(&evict);
        }
        let (sender, pending) = watch::channel(None);
        slots.insert(root.to_owned(), RootSlot::Pending(pending.clone()));
        let inner = Arc::clone(&self.inner);
        let key = root.to_owned();
        tokio::task::spawn_blocking(move || {
            let resolved = (inner.resolve)(&key);
            let mut slots = inner.slots.lock().unwrap_or_else(PoisonError::into_inner);
            match &resolved {
                Some(canonical) => {
                    slots.insert(key, RootSlot::Resolved(canonical.clone()));
                }
                None => {
                    slots.remove(&key);
                }
            }
            drop(slots);
            let _ = sender.send(Some(resolved));
        });
        Lookup::Wait(pending)
    }
}

impl RequestIdentity {
    /// Replace the directive's lexical project root with the daemon's canonical spelling
    /// (see [`canonical_project_root`]). The gateway calls this once, where it extracts the
    /// identity, so every later use sees the spelling Magic Context binds with.
    ///
    /// A root that cannot be canonicalized becomes [`ProjectScope::Unresolved`], never
    /// [`ProjectScope::Absent`]: the request did carry a directive, so it is a real turn
    /// that the request path must refuse rather than forward as if it were a title
    /// request.
    pub async fn canonicalize_project_root(
        mut self,
        canonicalizer: &ProjectRootCanonicalizer,
    ) -> Self {
        if let ProjectScope::Root(root) = &self.project_root {
            self.project_root = match canonicalizer.resolve(root).await {
                Ok(canonical) => ProjectScope::Root(canonical),
                Err(reason) => ProjectScope::Unresolved(reason),
            };
        }
        self
    }
}

/// Roots with fixed resolver behavior for this crate's request-path tests, which reach
/// the canonicalizer only through [`ProjectRootCanonicalizer::shared`]. Every other
/// root resolves exactly as in production.
#[cfg(test)]
pub(crate) mod test_roots {
    /// Under this prefix the resolver blocks past the request deadline, then fails.
    pub(crate) const STALLS: &str = "/thalamus-test-root-stalls/";
    /// Under this prefix the resolver fails at once, as on a permission error.
    pub(crate) const UNRESOLVABLE: &str = "/thalamus-test-root-unresolvable/";

    pub(super) fn resolve(root: &str) -> Option<String> {
        if root.starts_with(STALLS) {
            std::thread::sleep(
                super::CANONICAL_ROOT_DEADLINE + std::time::Duration::from_millis(500),
            );
            return None;
        }
        if root.starts_with(UNRESOLVABLE) {
            return None;
        }
        super::canonical_project_root(root)
    }
}

fn project_root_from_system_with_flavor(
    body: &serde_json::Value,
    flavor: PathFlavor,
) -> Option<String> {
    let mut root = None;

    let mut merge_text = |text: &str| {
        for candidate in scan_working_directories(text) {
            let Some(candidate) = project_root_key(candidate, flavor) else {
                return false;
            };
            match root.as_deref() {
                Some(existing) if existing != candidate => return false,
                Some(_) => {}
                None => root = Some(candidate),
            }
        }
        true
    };

    if let Some(system) = body.get("system") {
        match system {
            serde_json::Value::String(text) => {
                if !merge_text(text) {
                    return None;
                }
            }
            serde_json::Value::Array(blocks) => {
                for text in blocks.iter().filter_map(text_block) {
                    if !merge_text(text) {
                        return None;
                    }
                }
            }
            _ => {}
        }
    }

    if let Some(messages) = body.get("messages").and_then(serde_json::Value::as_array) {
        for content in messages.iter().filter_map(|message| {
            (message.get("role").and_then(serde_json::Value::as_str) == Some("system"))
                .then(|| message.get("content"))
                .flatten()
        }) {
            match content {
                serde_json::Value::String(text) => {
                    if !merge_text(text) {
                        return None;
                    }
                }
                serde_json::Value::Array(blocks) => {
                    for text in blocks.iter().filter_map(text_block) {
                        if !merge_text(text) {
                            return None;
                        }
                    }
                }
                _ => {}
            }
        }
    }

    root
}

fn text_block(value: &serde_json::Value) -> Option<&str> {
    (value.get("type").and_then(serde_json::Value::as_str) == Some("text"))
        .then(|| value.get("text").and_then(serde_json::Value::as_str))
        .flatten()
}

/// Find every working-directory directive in one native system text surface.
/// Claude Code carries a parent as `- Primary working directory: <path>` and a
/// subagent as `Working directory: <path>`.
///
/// Anchoring on the line start (after stripping a list marker), rather than using
/// a substring search, prevents ordinary prose and nested quotations from becoming
/// identity directives.
fn scan_working_directories(text: &str) -> impl Iterator<Item = &str> {
    text.lines().filter_map(|line| {
        let labeled = line.trim_start_matches(['-', ' ', '\t']);
        let path = labeled
            .strip_prefix("Primary working directory:")
            .or_else(|| labeled.strip_prefix("Working directory:"))?
            .trim();
        Some(path)
    })
}

/// Whether the request's system prompt marks it as a subagent turn. CC stamps
/// `cc_is_subagent=true` into the `system[0]` billing-header block on a subagent's
/// requests. This is the corroborating signal for the agent-id header: the two must
/// agree (present agent-id ⟺ subagent-marked), and a disagreement is treated as
/// untrusted (see [`classify_agent`]).
fn is_subagent_marked(body: &serde_json::Value) -> bool {
    let Some(system) = body.get("system") else {
        return false;
    };
    let first_text = match system {
        serde_json::Value::String(s) => s.as_str(),
        serde_json::Value::Array(blocks) => blocks
            .first()
            .and_then(|b| b.get("text"))
            .and_then(|t| t.as_str())
            .unwrap_or(""),
        _ => "",
    };
    first_text.contains("cc_is_subagent=true")
}

/// Classify a request as parent / subagent / untrusted from the agent-id header and
/// the `cc_is_subagent` body marker. The two signals must AGREE:
///   - neither present → `Parent` (a top-level conversation turn).
///   - both present (valid hex id + marker) → `Subagent(id)`.
///   - marker present but id missing/malformed → `Untrusted` (robustness pin: a
///     marked subagent we cannot key must never mint onto the parent).
///   - id present but marker absent, or any other disagreement → `Untrusted` (the
///     invariant `agent_id ⟺ cc_is_subagent` is broken; fail safe, do not guess).
///
/// Only `Parent` and `Subagent` are compactable; `Untrusted` forwards raw.
fn classify_agent(agent_id: Option<String>, subagent_marked: bool) -> AgentClass {
    match (agent_id, subagent_marked) {
        (None, false) => AgentClass::Parent,
        (Some(id), true) => AgentClass::Subagent(id),
        // Marked subagent with no trustworthy id, OR an id without the marker, OR a
        // malformed id (agent_id_from_headers already returned None for that) with
        // the marker — every disagreement is untrusted.
        _ => AgentClass::Untrusted,
    }
}

/// Extract the full compaction identity from a gateway request's headers and
/// decoded body. Returns `None` when there is no session-id (not a CC request we
/// can key), otherwise a [`RequestIdentity`] whose `project_root` is
/// [`ProjectScope::Absent`] for a request with no usable directive.
///
/// Headers are consumed once, so they are collected to classify the agent
/// (session-id + agent-id) before the body-derived signals are read.
pub fn extract_identity<'a, I>(headers: I, body: &serde_json::Value) -> Option<RequestIdentity>
where
    I: IntoIterator<Item = (&'a str, &'a str)>,
{
    let header_pairs: Vec<(&str, &str)> = headers.into_iter().collect();
    let session_id = session_id_from_headers(header_pairs.iter().copied())?;
    let agent_id = agent_id_from_headers(header_pairs.iter().copied());
    let agent = classify_agent(agent_id, is_subagent_marked(body));
    let project_root = match project_root_from_system(body) {
        Some(root) => ProjectScope::Root(root),
        None => ProjectScope::Absent,
    };
    Some(RequestIdentity {
        session_id,
        agent,
        project_root,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// The head is named by its bare session id, a subagent by session and agent id,
    /// and a subagent turn without a trustworthy agent id is not named at all.
    #[test]
    fn conversation_session_names_head_and_subagent_apart() {
        assert_eq!(
            conversation_session("sess-1", &AgentClass::Parent).as_deref(),
            Some("sess-1")
        );
        assert_eq!(
            conversation_session("sess-1", &AgentClass::Subagent("a1b2c3".into())).as_deref(),
            Some("sess-1/a1b2c3"),
            "a subagent must not be named as its head"
        );
        assert_eq!(conversation_session("sess-1", &AgentClass::Untrusted), None);
    }

    #[test]
    fn windows_native_absolute_roots_are_lexical_and_agree() {
        for (first, second, expected) in [
            (
                r"c:\Users\agent\project",
                "C:/Users/agent/project",
                "C:/Users/agent/project",
            ),
            (
                r"\\server\share\project",
                "//server/share/project",
                "//server/share/project",
            ),
            (
                r"\\?\c:\Users\agent\project",
                "//?/C:/Users/agent/project",
                "//?/C:/Users/agent/project",
            ),
            (
                r"\\?\UNC\server\share\project",
                "//?/UNC/server/share/project",
                "//?/UNC/server/share/project",
            ),
        ] {
            let body = json!({
                "system": format!("Working directory: {first}"),
                "messages": [{"role": "system", "content": [
                    {"type": "text", "text": format!("Primary working directory: {second}")}
                ]}]
            });
            assert_eq!(
                project_root_from_system_with_flavor(&body, PathFlavor::Windows).as_deref(),
                Some(expected)
            );
            let reversed = json!({"system": format!("Working directory: {second}\nWorking directory: {first}")});
            assert_eq!(
                project_root_from_system_with_flavor(&reversed, PathFlavor::Windows).as_deref(),
                Some(expected)
            );
        }
    }

    #[test]
    fn unix_scope_gate_rejects_windows_paths() {
        for path in [
            r"C:\Users\agent\project",
            "c:/Users/agent/project",
            r"\\server\share\project",
        ] {
            let body = json!({"system": format!("Working directory: {path}")});
            assert_eq!(
                project_root_from_system_with_flavor(&body, PathFlavor::Unix),
                None,
                "Unix gateway accepted a Windows root: {path}"
            );
            #[cfg(not(windows))]
            assert_eq!(project_root_from_system(&body), None);
        }
    }

    #[test]
    fn path_flavors_refuse_missing_relative_and_conflicting_roots() {
        for flavor in [PathFlavor::Unix, PathFlavor::Windows] {
            assert_eq!(
                project_root_from_system_with_flavor(&json!({}), flavor),
                None
            );
            for relative in [
                "project",
                "C:project",
                r"\project",
                r"\\server",
                r"\\server\",
            ] {
                let body = json!({"system": format!("Working directory: {relative}")});
                assert_eq!(project_root_from_system_with_flavor(&body, flavor), None);
            }
        }
        for (flavor, first, second) in [
            (PathFlavor::Unix, "/home/u/project", "/home/u/other"),
            (PathFlavor::Unix, "/home/u/project", "/home/u/./project"),
            (
                PathFlavor::Windows,
                "C:/Users/u/project",
                "D:/Users/u/project",
            ),
            (
                PathFlavor::Windows,
                "C:/Users/u/project",
                "C:/Users/u/Project",
            ),
            (
                PathFlavor::Windows,
                "//server/share/project",
                "//server/other/project",
            ),
        ] {
            let body = json!({"system": format!("Working directory: {first}\nWorking directory: {second}")});
            assert_eq!(project_root_from_system_with_flavor(&body, flavor), None);
        }
    }

    #[test]
    fn unix_absolute_roots_keep_their_exact_spelling() {
        for root in [
            "/",
            "/home/u/project",
            "//server/share/project",
            "/home/u/./project",
        ] {
            let body = json!({"system": format!("Working directory: {root}")});
            assert_eq!(
                project_root_from_system_with_flavor(&body, PathFlavor::Unix).as_deref(),
                Some(root)
            );
        }
    }

    #[test]
    fn extracts_session_id_case_insensitively() {
        let headers = [("X-Claude-Code-Session-Id", "abc-123"), ("accept", "*/*")];
        assert_eq!(
            session_id_from_headers(headers),
            Some("abc-123".to_string())
        );
    }

    #[test]
    fn empty_session_id_is_none() {
        let headers = [("x-claude-code-session-id", "   ")];
        assert_eq!(session_id_from_headers(headers), None);
    }

    #[test]
    fn missing_session_id_is_none() {
        let headers = [("accept", "*/*")];
        assert_eq!(session_id_from_headers(headers), None);
    }

    #[test]
    fn exact_instance_header_rejects_identical_and_conflicting_duplicates() {
        assert_eq!(
            exact_instance_token_from_headers([("x-ck-instance", "token")]),
            Some("token".to_string())
        );
        assert_eq!(
            exact_instance_token_from_headers([
                ("x-ck-instance", "token"),
                ("X-Ck-Instance", "token"),
            ]),
            None
        );
        assert_eq!(
            exact_instance_token_from_headers([
                ("x-ck-instance", "token-a"),
                ("x-ck-instance", "token-b"),
            ]),
            None
        );
    }

    #[test]
    fn real_cc_uuid_session_id_is_accepted() {
        let headers = [(
            "x-claude-code-session-id",
            "1b38334b-be45-480d-8673-4fcf7f36a77b",
        )];
        assert_eq!(
            session_id_from_headers(headers),
            Some("1b38334b-be45-480d-8673-4fcf7f36a77b".to_string())
        );
    }

    #[test]
    fn malformed_session_id_is_rejected() {
        // A store key must not carry path separators, spaces, or control bytes that a
        // crafted local request could use to collide or poison another session.
        for bad in [
            "../other-session",
            "a b c",
            "sess/../../etc",
            "sess\nid",
            "sess\u{0}id",
            "s;drop",
        ] {
            let headers = [("x-claude-code-session-id", bad)];
            assert_eq!(
                session_id_from_headers(headers),
                None,
                "malformed session id must be rejected: {bad:?}"
            );
        }
    }

    #[test]
    fn overlong_session_id_is_rejected() {
        let long = "a".repeat(MAX_SESSION_ID_LEN + 1);
        let headers = [("x-claude-code-session-id", long.as_str())];
        assert_eq!(session_id_from_headers(headers), None);
    }

    #[test]
    fn extracts_project_root_from_array_system() {
        let body = json!({
            "system": [
                { "type": "text", "text": "You are Claude." },
                { "type": "text", "text": "Env:\n- Primary working directory: /private/tmp/foo\n- Other: x" }
            ]
        });
        assert_eq!(
            project_root_from_system(&body),
            Some("/private/tmp/foo".to_string())
        );
    }

    #[test]
    fn extracts_project_root_from_string_system() {
        let body = json!({ "system": "- Primary working directory: /home/u/proj" });
        assert_eq!(
            project_root_from_system(&body),
            Some("/home/u/proj".to_string())
        );
    }

    #[test]
    fn no_working_directory_line_is_none() {
        let body = json!({ "system": [{ "type": "text", "text": "no cwd here" }] });
        assert_eq!(project_root_from_system(&body), None);
    }

    #[test]
    fn full_identity_extraction() {
        let headers = [("x-claude-code-session-id", "sess-9")];
        let body = json!({
            "system": [{ "type": "text", "text": "- Primary working directory: /w/p" }]
        });
        let id = extract_identity(headers, &body).unwrap();
        assert_eq!(id.session_id, "sess-9");
        assert_eq!(id.project_root, ProjectScope::Root("/w/p".to_string()));
    }

    #[test]
    fn identity_without_session_id_is_none() {
        let body = json!({ "system": "- Primary working directory: /w/p" });
        assert!(extract_identity([("accept", "*/*")], &body).is_none());
    }

    #[test]
    fn identity_without_project_root_still_has_session() {
        // Title-gen sub-request: has session-id, no working-directory line.
        let headers = [("x-claude-code-session-id", "sess-title")];
        let body = json!({ "system": [{ "type": "text", "text": "Generate a title." }] });
        let id = extract_identity(headers, &body).unwrap();
        assert_eq!(id.session_id, "sess-title");
        assert_eq!(id.project_root, ProjectScope::Absent);
    }

    // The agent classification is modeled on real CC 2.1.187 wire captures: a parent
    // turn has no agent-id header and no cc_is_subagent marker; a subagent turn has
    // both (a hex agent-id + the marker in system[0]).
    fn parent_body() -> serde_json::Value {
        json!({ "system": [
            { "type": "text", "text": "x-anthropic-billing-header: cc_version=2.1.187.b93; cc_entrypoint=sdk-cli;" },
            { "type": "text", "text": "- Primary working directory: /w/p" }
        ]})
    }
    fn subagent_body() -> serde_json::Value {
        json!({ "system": [
            { "type": "text", "text": "x-anthropic-billing-header: cc_version=2.1.187.94f; cc_entrypoint=sdk-cli; cc_is_subagent=true;" },
            { "type": "text", "text": "- Primary working directory: /w/p" }
        ]})
    }

    #[test]
    fn parent_turn_classifies_as_parent() {
        let id = extract_identity([("x-claude-code-session-id", "sid")], &parent_body()).unwrap();
        assert_eq!(id.agent, AgentClass::Parent);
        assert!(id.agent.is_compactable());
        assert_eq!(id.agent.agent_id(), None);
    }

    #[test]
    fn subagent_turn_classifies_with_its_hex_id() {
        let headers = [
            ("x-claude-code-session-id", "sid"),
            ("x-claude-code-agent-id", "a4668d5e43e7bd62d"),
        ];
        let id = extract_identity(headers, &subagent_body()).unwrap();
        assert_eq!(
            id.agent,
            AgentClass::Subagent("a4668d5e43e7bd62d".to_string())
        );
        assert!(id.agent.is_compactable());
        assert_eq!(id.agent.agent_id(), Some("a4668d5e43e7bd62d"));
    }

    #[test]
    fn subagent_marked_without_agent_id_is_untrusted_not_parent() {
        // Robustness pin: a request that CLAIMS to be a subagent (marker present) but
        // carries no agent-id must NOT key onto the parent. It fails safe → Untrusted
        // → not compactable, never mis-attributed to the parent lineage.
        let id = extract_identity([("x-claude-code-session-id", "sid")], &subagent_body()).unwrap();
        assert_eq!(id.agent, AgentClass::Untrusted);
        assert!(!id.agent.is_compactable());
    }

    #[test]
    fn malformed_agent_id_on_marked_turn_cannot_use_parent_path() {
        // A malformed agent-id is rejected. Because the body still marks this as a
        // subagent turn, extraction returns Untrusted and the caller forwards raw
        // instead of entering the parent's compaction path.
        let headers = [
            ("x-claude-code-session-id", "sid"),
            ("x-claude-code-agent-id", "not/hex\u{241f}inject"),
        ];
        let id = extract_identity(headers, &subagent_body()).unwrap();
        assert_ne!(id.agent, AgentClass::Parent);
        assert_eq!(id.agent, AgentClass::Untrusted);
        assert!(!id.agent.is_compactable());
    }

    #[test]
    fn real_subagent_now_reaches_compaction_with_parsed_root() {
        // The joint-drive regression: a real subagent (marker + "Working directory:")
        // must now classify as a compactable Subagent WITH a parsed project_root, so it
        // reaches the transform under a composite key instead of forwarding raw.
        let headers = [
            ("x-claude-code-session-id", "sid"),
            ("x-claude-code-agent-id", "a4668d5e43e7bd62d"),
        ];
        let body = json!({ "system": [
            { "type": "text", "text": "x-anthropic-billing-header: cc_is_subagent=true;" },
            { "type": "text", "text": "You are an agent.\nWorking directory: /w/p\nDo the task." }
        ]});
        let id = extract_identity(headers, &body).unwrap();
        assert!(matches!(id.agent, AgentClass::Subagent(_)));
        assert!(id.agent.is_compactable());
        assert_eq!(id.project_root.root(), Some("/w/p"));
    }

    #[test]
    fn subagent_without_parseable_dir_is_the_parse_miss_condition() {
        // The counter's trigger: subagent-marked + trusted id, but no working-directory
        // line at all → classified Subagent yet project_root None. The serve loop counts
        // exactly this (subagent + project_root.is_none()) as a format-drift tripwire.
        let headers = [
            ("x-claude-code-session-id", "sid"),
            ("x-claude-code-agent-id", "a4668d5e43e7bd62d"),
        ];
        let body = json!({ "system": [
            { "type": "text", "text": "cc_is_subagent=true;" },
            { "type": "text", "text": "You are an agent with no directory directive." }
        ]});
        let id = extract_identity(headers, &body).unwrap();
        assert!(matches!(id.agent, AgentClass::Subagent(_)));
        assert_eq!(id.project_root, ProjectScope::Absent);
    }

    #[test]
    fn parses_parent_primary_working_directory_format() {
        // The parent prompt shape: "- Primary working directory: <path>".
        let body = json!({ "system": [
            { "type": "text", "text": "preamble\n - Primary working directory: /w/p\nmore" }
        ]});
        assert_eq!(project_root_from_system(&body).as_deref(), Some("/w/p"));
    }

    #[test]
    fn parses_subagent_working_directory_format() {
        // The subagent prompt shape: "Working directory: <path>" (no "Primary", no
        // leading list marker). This is the format the joint drive found unparsed.
        let body = json!({ "system": [
            { "type": "text", "text": "You are an agent.\nWorking directory: /w/p\nGiven the task" }
        ]});
        assert_eq!(project_root_from_system(&body).as_deref(), Some("/w/p"));
    }

    #[test]
    fn working_directory_prose_without_label_does_not_match() {
        // Anchor-on-line-start guard: prose mentioning "the current working directory"
        // must NOT be mistaken for the directive (it has no leading label + colon).
        let body = json!({ "system": [
            { "type": "text", "text": "consider it in the context of the current working directory. For example" }
        ]});
        assert_eq!(project_root_from_system(&body), None);
    }

    #[test]
    fn agent_id_without_marker_is_untrusted() {
        // The consistency invariant agent_id ⟺ cc_is_subagent broken the other way
        // (id present, marker absent) is also untrusted — never guessed as a subagent.
        let headers = [
            ("x-claude-code-session-id", "sid"),
            ("x-claude-code-agent-id", "a4668d5e43e7bd62d"),
        ];
        let id = extract_identity(headers, &parent_body()).unwrap();
        assert_eq!(id.agent, AgentClass::Untrusted);
    }

    /// The daemon's canonical root for a directive reached through a symlinked directory
    /// and ending in components that do not exist yet: the existing ancestor resolves and
    /// the missing tail is re-appended, exactly as `cortexkit-paths` does for a bind.
    #[cfg(unix)]
    #[test]
    fn canonical_root_follows_symlinks_and_keeps_a_missing_tail() {
        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().join("real");
        std::fs::create_dir_all(real.join("project")).unwrap();
        std::os::unix::fs::symlink(&real, dir.path().join("link")).unwrap();
        let spelled = dir.path().join("link/project");
        let daemon = cortexkit_paths::ProjectRootId::from_path_allowing_missing(&spelled).unwrap();
        let canonical = canonical_project_root(spelled.to_str().unwrap()).unwrap();
        assert_eq!(canonical, daemon.as_path().to_str().unwrap());
        assert_ne!(canonical, spelled.to_str().unwrap());
        assert!(canonical.ends_with("/real/project"));

        let missing = dir.path().join("link/project/not-yet/created");
        let canonical = canonical_project_root(missing.to_str().unwrap()).unwrap();
        assert!(canonical.ends_with("/real/project/not-yet/created"));
        assert_eq!(
            canonical,
            cortexkit_paths::ProjectRootId::from_path_allowing_missing(&missing)
                .unwrap()
                .as_path()
                .to_str()
                .unwrap()
        );
    }

    fn counting(
        answer: impl Fn(&str) -> Option<String> + Send + Sync + 'static,
    ) -> (RootResolver, Arc<std::sync::atomic::AtomicUsize>) {
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = Arc::clone(&calls);
        let resolver: RootResolver = Arc::new(move |root: &str| {
            counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            answer(root)
        });
        (resolver, calls)
    }

    /// Steady-state turns pay no filesystem call: one resolution per new root, shared
    /// by concurrent requests, and the cache never grows past its bound.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn canonicalizer_resolves_each_root_once_and_stays_bounded() {
        let (resolver, calls) = counting(|root| {
            std::thread::sleep(Duration::from_millis(50));
            Some(format!("/canonical{root}"))
        });
        let canonicalizer = ProjectRootCanonicalizer::new(resolver, 2, Duration::from_secs(5));
        let (first, second) =
            tokio::join!(canonicalizer.resolve("/a"), canonicalizer.resolve("/a"));
        assert_eq!(first.as_deref(), Ok("/canonical/a"));
        assert_eq!(second.as_deref(), Ok("/canonical/a"));
        for _ in 0..5 {
            assert_eq!(
                canonicalizer.resolve("/a").await.as_deref(),
                Ok("/canonical/a")
            );
        }
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);

        for root in ["/b", "/c", "/d"] {
            canonicalizer.resolve(root).await.unwrap();
        }
        assert!(canonicalizer.inner.slots.lock().unwrap().len() <= 2);
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 4);
    }

    /// A stalled filesystem never holds a turn past the deadline. The resolution keeps
    /// running off the async workers and serves later turns once it answers.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stalled_resolution_releases_the_turn_and_fills_the_cache_later() {
        let (release, gate) = std::sync::mpsc::channel::<()>();
        let gate = Mutex::new(gate);
        let (resolver, calls) = counting(move |root| {
            gate.lock().unwrap().recv().unwrap();
            Some(format!("/canonical{root}"))
        });
        let canonicalizer = ProjectRootCanonicalizer::new(resolver, 4, Duration::from_millis(100));
        let started = std::time::Instant::now();
        assert_eq!(
            canonicalizer.resolve("/stalled").await,
            Err(UnresolvedRoot::Stalled)
        );
        assert!(started.elapsed() < Duration::from_secs(2));
        // A second turn while the first resolution is still stalled shares it rather
        // than parking another blocking thread.
        assert_eq!(
            canonicalizer.resolve("/stalled").await,
            Err(UnresolvedRoot::Stalled)
        );
        release.send(()).unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            if let Ok(canonical) = canonicalizer.resolve("/stalled").await {
                assert_eq!(canonical, "/canonical/stalled");
                break;
            }
            assert!(std::time::Instant::now() < deadline, "cache never filled");
        }
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    /// A root that cannot be resolved is retried on the next turn, so a directory that
    /// becomes readable later is picked up, and the identity records it as unresolved
    /// rather than as a request with no directive.
    #[tokio::test]
    async fn unresolvable_root_is_not_cached() {
        let (resolver, calls) = counting(|_| None);
        let canonicalizer = ProjectRootCanonicalizer::new(resolver, 4, Duration::from_secs(5));
        assert_eq!(
            canonicalizer.resolve("/gone").await,
            Err(UnresolvedRoot::Unresolvable)
        );
        assert_eq!(
            canonicalizer.resolve("/gone").await,
            Err(UnresolvedRoot::Unresolvable)
        );
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
        let identity = RequestIdentity {
            session_id: "s".into(),
            agent: AgentClass::Parent,
            project_root: ProjectScope::Root("/gone".into()),
        }
        .canonicalize_project_root(&canonicalizer)
        .await;
        assert_eq!(
            identity.project_root,
            ProjectScope::Unresolved(UnresolvedRoot::Unresolvable)
        );
        assert_eq!(identity.project_root.root(), None);
    }

    /// A root still unresolved at the deadline marks the identity stalled, and a request
    /// with no directive stays absent without touching the filesystem: the two must
    /// never look alike to the request path.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stalled_root_and_a_missing_directive_stay_distinct_scopes() {
        let (release, gate) = std::sync::mpsc::channel::<()>();
        let gate = Mutex::new(gate);
        let (resolver, calls) = counting(move |root| {
            let _ = gate.lock().unwrap().recv();
            Some(root.to_owned())
        });
        let canonicalizer = ProjectRootCanonicalizer::new(resolver, 4, Duration::from_millis(50));
        let identity = |project_root| RequestIdentity {
            session_id: "s".into(),
            agent: AgentClass::Parent,
            project_root,
        };
        let stalled = identity(ProjectScope::Root("/slow".into()))
            .canonicalize_project_root(&canonicalizer)
            .await;
        assert_eq!(
            stalled.project_root,
            ProjectScope::Unresolved(UnresolvedRoot::Stalled)
        );
        let absent = identity(ProjectScope::Absent)
            .canonicalize_project_root(&canonicalizer)
            .await;
        assert_eq!(absent.project_root, ProjectScope::Absent);
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        release.send(()).unwrap();
    }

    /// With every slot held by a resolution that has not answered, a new root is not
    /// started at all and reports as stalled.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_saturated_canonicalizer_reports_a_new_root_as_stalled() {
        let (release, gate) = std::sync::mpsc::channel::<()>();
        let gate = Mutex::new(gate);
        let (resolver, calls) = counting(move |root| {
            let _ = gate.lock().unwrap().recv();
            Some(root.to_owned())
        });
        let canonicalizer = ProjectRootCanonicalizer::new(resolver, 1, Duration::from_millis(50));
        assert_eq!(
            canonicalizer.resolve("/first").await,
            Err(UnresolvedRoot::Stalled)
        );
        assert_eq!(
            canonicalizer.resolve("/second").await,
            Err(UnresolvedRoot::Stalled)
        );
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        release.send(()).unwrap();
    }
}
