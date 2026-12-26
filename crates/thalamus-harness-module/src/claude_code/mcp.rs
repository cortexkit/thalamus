//! The MCP server that serves Claude Code sessions their plan's tools.
//!
//! The module runs one server on loopback for all the Claude Code sessions it hosts. Each
//! session's `claude` process is handed [`config_for`] in `--mcp-config` (with
//! `--strict-mcp-config`, so it is the only tool source): the server's address and a
//! token of the session's own, sent with every request in the [`TOKEN_HEADER`] header. The
//! token names the session, and a request without a token the server handed out is
//! refused before any work.
//!
//! A session's tools are its plan's, under the plan's names, descriptions and schemas
//! ([`PlanTools::list`]); Claude Code adds its prefix to each name on its side
//! (`super::tool_names`). Each call runs in the module's tool lane, as OpenCode 2's and
//! Pi's plan tools do ([`ModuleLane`]).
//!
//! The transport is MCP's streamable HTTP, without sessions: every message is a POST of
//! one JSON-RPC message to [`PATH`]. A tool call is answered as a stream of server-sent
//! events, so a call held for many minutes (one waiting on a person's consent, or a long
//! task) stays within Claude Code's limits. Claude Code 2.1.318 gives an HTTP server's
//! request 60 seconds to its first byte, aborts a tool call that has sent neither its result
//! nor a progress notification for five minutes (it looks every 30 seconds), and ends any
//! call after `MCP_TOOL_TIMEOUT`, which the module sets as long as it goes ([`ENVIRONMENT`]).
//! The stream starts at once, and a progress notification follows every
//! [`keepalive`](set_keepalive_for_test) while the call runs, under the progress token
//! Claude Code puts on every call. A call the plan bounds is stopped at its bound, as the
//! OpenCode 2 plugin and the Pi extension stop one; a call Claude Code cancels
//! (`notifications/cancelled`) is stopped in the lane. A call runs apart from the stream
//! that asked for it: a stream that closes under it (a dropped connection, or a process
//! that exited and is started again with `--resume`) leaves it running, and a repeat of
//! its key is answered from its record ([`PlanTools::key`]).
//!
//! A session's tools can change while its process runs: the server says it serves a list
//! that changes (`listChanged`), keeps open the event stream Claude Code asks for with a
//! `GET` once connected, and tells it there that the list changed
//! ([`Server::list_changed`]); Claude Code 2.1.318 then asks for the list again.
use bytes::Bytes;
use http_body_util::{combinators::BoxBody, BodyExt, Full, Limited, StreamBody};
use hyper::body::{Frame, Incoming};
use hyper::{Method, Request, Response, StatusCode};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

mod lane;
pub(crate) mod reply;

pub use crate::runner::structured::SubmitOrder;
pub use lane::{CallKeys, ModuleLane, Unkeyed, AMBIGUOUS, NOT_FOUND, NO_LONGER_HELD};

/// The text a call of a tool the session's plan doesn't name is refused with, unrun. The
/// runner's reader of Claude Code's stored results recognises it
/// (`runner::tool_calls::gate_refusal`).
// Crate split compatibility: use the runner's shared refusal when Claude Code is a crate.
pub use crate::runner::store::entry_codec::TOOL_NOT_SELECTED;

/// The one path the server answers on.
pub const PATH: &str = "/mcp";

/// The request header that carries a session's token.
pub const TOKEN_HEADER: &str = "x-thalamus-session-token";

/// The environment a hosted `claude` process needs, beside [`config_for`], for the plan's
/// tools to reach the model as the plan defines them: Claude Code 2.1.318 cuts an MCP
/// tool's description at 4,096 characters unless told a longer limit. It also ends every call
/// after about 28 hours, and a call can wait for a person's approval over a weekend or a
/// holiday, so it gets the longest time that its timer takes, 24 days ([`HELD_CALL_FOR`]).
pub const ENVIRONMENT: &[(&str, &str)] = &[
    ("CLAUDE_CODE_MAX_MCP_DESCRIPTION_LENGTH", "1000000"),
    ("MCP_TOOL_TIMEOUT", "2147483647"),
];

/// How long an agent waits for a held tool call at most. A provider may hold a call until a
/// person approves it.
pub(crate) const HELD_CALL_FOR: Duration = Duration::from_millis(i32::MAX as u64);

/// The MCP revisions the server speaks, newest first. Claude Code 2.1.318 offers the newest
/// of these; it first asks for a later revision with `server/discover`, which the server
/// refuses as a method it doesn't know, and Claude Code then falls back to `initialize`.
const PROTOCOL_VERSIONS: [&str; 3] = ["2025-11-25", "2025-06-18", "2025-03-26"];

/// Claude Code persists a tool result longer than this many characters to a file and
/// shows the model a preview, unless the tool lists a larger limit. Plan tools bound their
/// own results in the lane, so the server lists a limit no result reaches.
const RESULT_CHARS: u64 = 1_000_000_000;

/// How long Claude Code is given to ask for a session's tools again once told they
/// changed. Claude Code 2.1.318 asks within 50 ms, and no more than once a second.
pub const RELIST_WAIT: Duration = Duration::from_secs(3);

/// The longest upload a request may carry, and how long it may take to arrive.
const UPLOAD_LIMIT: usize = 4 * 1024 * 1024;
const UPLOAD_DEADLINE: Duration = Duration::from_secs(10);
const HEADER_DEADLINE: Duration = Duration::from_secs(10);
// Each active session can keep an event stream open alongside its POST connections.
const MAX_CONNECTIONS: usize = 256;

/// How often a running call's stream carries a progress notification: well inside Claude
/// Code's five-minute idle limit. Settable for tests.
static KEEPALIVE_MS: AtomicU64 = AtomicU64::new(20_000);

/// Make running calls send their progress notifications every `every`, for a test.
pub fn set_keepalive_for_test(every: Duration) {
    KEEPALIVE_MS.store(every.as_millis().max(1) as u64, Ordering::Relaxed);
}

fn keepalive() -> Duration {
    Duration::from_millis(KEEPALIVE_MS.load(Ordering::Relaxed))
}

/// How long a call whose provider is unreachable waits before it is started again. The
/// tool lane answers `recovering` for a keyed call of a provider it is waiting for, and
/// the OpenCode 2 plugin and the Pi extension ask again for it the same way; the lane
/// itself answers the call as failed once its wait for the provider has run out.
const RECOVERING_RETRY: Duration = Duration::from_secs(1);

/// One step of a plan tool call, as the module's tool lane takes it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CallStep {
    /// Start the call and wait for it for a while.
    Start,
    /// Wait again for a call an earlier step left pending.
    Wait,
    /// Stop the call.
    Stop,
}

/// What the gate made of a call's `tool_use` id ([`PlanTools::key`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CallKey {
    /// The call's durable key, `<provider message id>/<tool_use id>`; `None` from tools
    /// that know their calls by the model's call id alone.
    pub key: Option<String>,
    /// Whether the call already has a record: it is then answered from that, whatever the
    /// plan offers now.
    pub recorded: bool,
}

/// A session's plan tools, as the server serves them.
#[async_trait::async_trait]
pub trait PlanTools: Send + Sync {
    /// The session's tool definitions as its plan holds them (`name`, `description`,
    /// `input_schema`, and the `reply` bounds a tool declares).
    async fn list(&self) -> Result<Vec<Value>, &'static str>;
    /// The server was asked for a call. [`Self::call_answered`] follows, also for a call that
    /// is refused or stopped.
    fn call_opened(&self) {}
    /// The server is done with a call, and its answer is on its way.
    fn call_answered(&self) {}
    /// Identify the native tool call this HTTP request answers. Claude Code supplies the
    /// call id explicitly; another client must prove its id from its own durable record.
    async fn native_call_id(&self, params: &Value) -> Option<String> {
        params["_meta"][TOOL_USE_ID].as_str().map(str::to_owned)
    }
    /// What to tell the model about a tool this run offered before the current plan removed it.
    fn mid_run_removal_reason(&self, _name: &str) -> Result<Option<String>, &'static str> {
        Ok(None)
    }
    /// The key of the call the model names `tool_use`, or the text the call is refused
    /// with, unrun. Asked before the plan is, so a call that already has a record is
    /// answered from it even when its tool is gone.
    async fn key(&self, _tool_use: &str) -> Result<CallKey, &'static str> {
        Ok(CallKey {
            key: None,
            recorded: false,
        })
    }
    /// Answer calls owned by the run's structured lane before any provider dispatch.
    async fn structured(&self, _call: &Value) -> Result<Option<Value>, &'static str> {
        Ok(None)
    }
    /// Check whether a new keyed provider call may dispatch after [`Self::structured`] declines it.
    fn check_new_dispatch(&self, _key: &str) -> Result<(), &'static str> {
        Ok(())
    }
    /// One step of the call `call` names (`call_id`, the `call_key` [`Self::key`] gave,
    /// and for [`CallStep::Start`] `tool` and `args`). Answers the call's settled reply,
    /// `{"result": <outcome>}`, or `{"pending": true}` while it still runs (the server then
    /// asks again with [`CallStep::Wait`], without a time limit once `held` is true), or `{"accepted": false, "reason": ..}` when it
    /// was refused.
    async fn step(&self, step: CallStep, call: &Value) -> Result<Value, &'static str>;
    /// How long the plan's own checks of the call `call` names have taken so far. The time
    /// isn't the tool's, so it doesn't count against how long the call may run.
    fn check_time(&self, _call: &Value) -> Duration {
        Duration::ZERO
    }
    /// The call `key` names, which has no record yet, passed the server's checks and is
    /// about to run.
    fn dispatched(&self, _key: &str) {}
    /// `result`, the tool's answer to `call` as the client is about to be sent it, with what
    /// else the model is to read there. Only for a client that stores an answer as the
    /// tool server gave it, and whose requests the module therefore can't add to later.
    async fn with_notes(&self, _call: &Value, result: Value) -> Value {
        result
    }
}

/// The `--mcp-config` JSON that connects a Claude Code session to the server at `url` (a
/// [`Listener`]'s) with its token from [`Server::admit`].
///
/// `alwaysLoad` keeps every plan tool in each request's tool list: Claude Code otherwise
/// may hold an MCP server's tools back behind its tool search.
pub fn config_for(url: &str, token: &str) -> Value {
    json!({"mcpServers": {super::tool_names::SERVER: {
        "type": "http",
        "url": format!("{url}{PATH}"),
        "headers": {TOKEN_HEADER: token},
        "alwaysLoad": true,
    }}})
}

/// The server: the sessions it serves, by token.
#[derive(Default)]
pub struct Server {
    sessions: Mutex<Vec<Arc<Admitted>>>,
    /// Admissions whose tokens are refused now but whose calls may still run: those of a
    /// process that exited, or that a later admission of its session replaced. Their
    /// calls are stopped when the session is released.
    retired: Mutex<Vec<std::sync::Weak<Admitted>>>,
    /// The tasks running its calls, so a test can end them as a module process's exit
    /// does ([`Server::abort_calls`]).
    #[cfg(test)]
    runs: Arc<Mutex<Vec<tokio::task::AbortHandle>>>,
    /// For tests: holds `tools/list` answers ([`Server::hold_tool_lists`]).
    #[cfg(test)]
    list_hold: Arc<ListHold>,
}

/// For tests: while `held` is true, every `tools/list` answer waits, so a test sees what a
/// client does before its tools are listed. `waiting` counts the requests held so far.
#[cfg(test)]
#[derive(Default)]
struct ListHold {
    held: tokio::sync::watch::Sender<bool>,
    waiting: AtomicU64,
}

/// A session the server serves.
struct Admitted {
    /// Claude Code's id for the session, which the module hosts it under.
    session: String,
    token: String,
    tools: Arc<dyn PlanTools>,
    /// The calls running for the session, by their JSON-RPC request id (as JSON text),
    /// each with the way to stop it.
    calls: Mutex<Calls>,
    /// The event streams the client opened with a `GET` for the server's own messages,
    /// oldest first, each while it is open. Claude Code keeps one and is told on the
    /// newest ([`Server::list_changed`]); Antigravity keeps one per MCP connection and is
    /// told on each ([`Server::list_changed_on_connections`]).
    events: Mutex<Vec<tokio::sync::mpsc::Sender<Bytes>>>,
    /// How many times the session's tool list was served, so a change's sender can tell
    /// that Claude Code asked for it again ([`Server::list_changed`]).
    listed: tokio::sync::watch::Sender<u64>,
    /// When the tool list was last served ([`Server::listed_on_connections`]).
    last_listed: Mutex<Option<tokio::time::Instant>>,
    /// How many `initialize` requests were answered under the token: one for each MCP
    /// connection the client opened ([`Server::listed_on_connections`]).
    initialized: AtomicU64,
    /// The server's list of the tasks running calls ([`Server::abort_calls`]).
    #[cfg(test)]
    runs: Arc<Mutex<Vec<tokio::task::AbortHandle>>>,
    #[cfg(test)]
    list_hold: Arc<ListHold>,
}

#[derive(Default)]
struct Calls {
    closed: bool,
    pending: HashMap<String, (u64, tokio::sync::oneshot::Sender<()>)>,
}

/// A request can be cancelled while its tool and key are still being resolved. Dropping
/// the registration removes it even if the HTTP task is dropped during that lookup.
struct Registration {
    admission: Arc<Admitted>,
    key: String,
    number: u64,
}

impl Registration {
    /// Dispatch and cancellation take the same lock, so a stop that wins the lock first
    /// prevents this request from executing its tool.
    fn begin(&self) -> bool {
        self.admission
            .calls
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .pending
            .get(&self.key)
            .is_some_and(|(number, _)| *number == self.number)
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        self.admission.forget(&self.key, self.number);
    }
}

impl Admitted {
    fn register(
        self: &Arc<Self>,
        id: &Value,
    ) -> Option<(Registration, tokio::sync::oneshot::Receiver<()>)> {
        let mut calls = self.calls.lock().unwrap_or_else(|p| p.into_inner());
        if calls.closed {
            return None;
        }
        let key = id.to_string();
        let number = CALLS.fetch_add(1, Ordering::Relaxed);
        let (stop, stopped) = tokio::sync::oneshot::channel();
        calls.pending.insert(key.clone(), (number, stop));
        Some((
            Registration {
                admission: self.clone(),
                key,
                number,
            },
            stopped,
        ))
    }

    /// Stop the call request `id` started, if it runs.
    fn stop(&self, id: &str) {
        let stop = self
            .calls
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .pending
            .remove(id);
        if let Some((_, stop)) = stop {
            let _ = stop.send(());
        }
    }
}

/// 32 bytes from the operating system's generator, as 64 lowercase hex characters.
fn secret() -> String {
    use rand::RngCore;
    let mut bytes = [0u8; 32];
    rand::rngs::OsRng.fill_bytes(&mut bytes);
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// A comparison that takes as long whichever byte differs, so a caller can't find a
/// token by timing the server's refusals.
fn secret_eq(expected: &str, supplied: &str) -> bool {
    if expected.len() != supplied.len() {
        return false;
    }
    let mut difference = 0u8;
    for (a, b) in expected.bytes().zip(supplied.bytes()) {
        difference = std::hint::black_box(difference | (a ^ b));
    }
    difference == 0
}

impl Server {
    pub fn new() -> Arc<Self> {
        Arc::default()
    }

    /// End every task running a call this server took, as the module process's exit
    /// does: a test that starts the module again in the same process stops the earlier
    /// server's calls from going on beside the new module's.
    #[cfg(test)]
    pub(crate) fn abort_calls(&self) {
        for run in self
            .runs
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .drain(..)
        {
            run.abort();
        }
    }

    /// Serve `session` (Claude Code's session id) its plan's `tools`, answering the token
    /// its `claude` process is to send ([`config_for`]). A session served before gets a
    /// new token, and its old one is refused from now on; the calls the old one started
    /// run on.
    pub fn admit(&self, session: &str, tools: Arc<dyn PlanTools>) -> String {
        let token = secret();
        let admitted = Arc::new(Admitted {
            session: session.to_owned(),
            token: token.clone(),
            tools,
            calls: Mutex::default(),
            events: Mutex::default(),
            listed: tokio::sync::watch::Sender::new(0),
            last_listed: Mutex::default(),
            initialized: AtomicU64::new(0),
            #[cfg(test)]
            runs: self.runs.clone(),
            #[cfg(test)]
            list_hold: self.list_hold.clone(),
        });
        {
            let mut sessions = self.sessions.lock().unwrap_or_else(|p| p.into_inner());
            let replaced: Vec<_> = sessions
                .iter()
                .filter(|other| other.session == session)
                .cloned()
                .collect();
            sessions.retain(|other| other.session != session);
            sessions.push(admitted);
            self.retire(replaced);
        }
        token
    }

    /// Refuse `session`'s `token` from now on, as the process given it exited, leaving the
    /// calls it started running: a process started again for the session (`--resume`)
    /// asks for them again by their keys. A newer token the session was admitted with
    /// stays served: that process may already run.
    pub fn revoke(&self, session: &str, token: &str) {
        {
            let mut sessions = self.sessions.lock().unwrap_or_else(|p| p.into_inner());
            let revoked: Vec<_> = sessions
                .iter()
                .filter(|other| other.session == session && secret_eq(&other.token, token))
                .cloned()
                .collect();
            sessions.retain(|other| !(other.session == session && secret_eq(&other.token, token)));
            self.retire(revoked);
        }
    }

    /// Stop serving `session`, which is no longer hosted: its token is refused from now
    /// on, and every call its admissions started is stopped, since no answer can reach a
    /// process that is gone.
    pub fn release(&self, session: &str) {
        let mut sessions = self.sessions.lock().unwrap_or_else(|p| p.into_inner());
        sessions.retain(|active| {
            if active.session == session {
                active.stop_all();
                false
            } else {
                true
            }
        });
        let mut retired = self.retired.lock().unwrap_or_else(|p| p.into_inner());
        retired.retain(|old| match old.upgrade() {
            Some(old) if old.session == session => {
                old.stop_all();
                false
            }
            Some(_) => true,
            None => false,
        });
    }

    /// Tell the process `session` (Claude Code's session id) runs that its tools changed,
    /// on the event stream it keeps open, and wait up to `wait` for it to ask for them
    /// again. Answers whether it did; not when no stream is open, which Claude Code opens
    /// only once connected, or when it didn't ask in time.
    pub async fn list_changed(&self, session: &str, wait: Duration) -> bool {
        let admitted = self
            .sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .find(|admitted| admitted.session == session)
            .cloned();
        let Some(admitted) = admitted else {
            return false;
        };
        let events = admitted.open_events().pop();
        let Some(events) = events else {
            return false;
        };
        // Watched from before the notification goes out, so a list served at once counts.
        let mut listed = admitted.listed.subscribe();
        let before = *listed.borrow_and_update();
        let notification =
            event(&json!({"jsonrpc": "2.0", "method": "notifications/tools/list_changed"}));
        tokio::time::timeout(wait, async {
            events.send(notification).await.is_ok()
                && listed.wait_for(|count| *count > before).await.is_ok()
        })
        .await
        .unwrap_or(false)
    }

    /// Wait up to `wait` until the client given `token` has had its tool list served on
    /// every MCP connection it initialized, and on at least `connections` of them (a client
    /// can list on one connection before it opens the next). Answers when the list was last
    /// served, or `None` when the token isn't served or `wait` passed first. A connection
    /// whose list was refused keeps the wait going.
    pub async fn listed_on_connections(
        &self,
        token: &str,
        connections: u64,
        wait: Duration,
    ) -> Option<tokio::time::Instant> {
        let admitted = self.admitted(token)?;
        let mut listed = admitted.listed.subscribe();
        // Another `initialize` only raises the count to reach, so the answer can change
        // only when a list is served, which wakes this wait.
        tokio::time::timeout(
            wait,
            listed.wait_for(|count| {
                *count >= connections && *count >= admitted.initialized.load(Ordering::Acquire)
            }),
        )
        .await
        .ok()?
        .ok()?;
        let last = *admitted
            .last_listed
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        last
    }

    /// Tell the client given `token` that its tools changed, on every event stream it keeps
    /// open, and wait up to `wait` until it has asked for the list again once for each of
    /// those streams. A client with fewer than `connections` streams open isn't told: one
    /// of its MCP connections would keep its old list. Answers when the list was last
    /// served, or `None` when the token isn't served, too few streams are open, or `wait`
    /// passed first.
    pub async fn list_changed_on_connections(
        &self,
        token: &str,
        connections: u64,
        wait: Duration,
    ) -> Option<tokio::time::Instant> {
        let admitted = self.admitted(token)?;
        let streams = admitted.open_events();
        let told = u64::try_from(streams.len()).ok()?;
        if told < connections.max(1) {
            return None;
        }
        // Watched from before the notifications go out, so a list served at once counts.
        let mut listed = admitted.listed.subscribe();
        let before = *listed.borrow_and_update();
        let notification =
            event(&json!({"jsonrpc": "2.0", "method": "notifications/tools/list_changed"}));
        tokio::time::timeout(wait, async {
            for stream in &streams {
                stream.send(notification.clone()).await.ok()?;
            }
            listed
                .wait_for(|count| *count >= before + told)
                .await
                .ok()?;
            Some(())
        })
        .await
        .ok()??;
        let last = *admitted
            .last_listed
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        last
    }

    /// For tests: while `held`, every `tools/list` answer waits; releasing answers them.
    #[cfg(all(test, any(target_os = "linux", windows)))]
    pub(crate) fn hold_tool_lists(&self, held: bool) {
        self.list_hold.held.send_replace(held);
    }

    /// For tests: how many `tools/list` requests were held so far.
    #[cfg(all(test, any(target_os = "linux", windows)))]
    pub(crate) fn held_tool_lists(&self) -> u64 {
        self.list_hold.waiting.load(Ordering::Acquire)
    }

    /// Keep `old` admissions reachable for [`Self::release`] while their calls run;
    /// admissions whose calls all ended are forgotten here. The sessions lock stays held
    /// during the move so release can't miss an admission between the two lists.
    fn retire(&self, old: Vec<Arc<Admitted>>) {
        let mut retired = self.retired.lock().unwrap_or_else(|p| p.into_inner());
        retired.retain(|old| old.strong_count() > 0);
        retired.extend(old.iter().map(Arc::downgrade));
    }

    /// The session `token` names, if the server serves one under it.
    fn admitted(&self, token: &str) -> Option<Arc<Admitted>> {
        let sessions = self.sessions.lock().unwrap_or_else(|p| p.into_inner());
        // Every token is compared, so the time a refusal takes says nothing about which
        // tokens exist.
        let mut found = None;
        for admitted in sessions.iter() {
            if secret_eq(&admitted.token, token) {
                found = Some(admitted.clone());
            }
        }
        found
    }

    /// For tests: whether the server serves a session under `token`.
    #[cfg(test)]
    #[cfg(unix)]
    pub(crate) fn admits(&self, token: &str) -> bool {
        self.admitted(token).is_some()
    }

    #[cfg(test)]
    pub(crate) fn tool_lists(&self, session: &str) -> Option<u64> {
        self.sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .find(|admitted| admitted.session == session)
            .map(|admitted| *admitted.listed.borrow())
    }
}

impl Admitted {
    /// Stop every call running for the session.
    fn stop_all(&self) {
        let mut calls = self.calls.lock().unwrap_or_else(|p| p.into_inner());
        calls.closed = true;
        for (_, (_, stop)) in calls.pending.drain() {
            let _ = stop.send(());
        }
    }

    /// The event streams still open, oldest first; closed ones are forgotten.
    fn open_events(&self) -> Vec<tokio::sync::mpsc::Sender<Bytes>> {
        let mut events = self.events.lock().unwrap_or_else(|p| p.into_inner());
        events.retain(|events| !events.is_closed());
        events.clone()
    }

    /// The event stream a client opens with a `GET` for the server's own messages: it
    /// carries the notification that the session's tools changed. It joins the streams
    /// the session opened before, and stays open until the client closes it, carrying a
    /// comment every [`keepalive`] so an idle stream isn't taken for a dead one.
    fn event_stream(&self) -> Response<Body> {
        let (frames, stream) = tokio::sync::mpsc::channel::<Bytes>(8);
        {
            let mut events = self.events.lock().unwrap_or_else(|p| p.into_inner());
            events.retain(|events| !events.is_closed());
            events.push(frames.clone());
        }
        tokio::spawn(async move {
            let _ = frames.send(Bytes::from_static(b": open\n\n")).await;
            loop {
                tokio::time::sleep(keepalive()).await;
                // A stream Claude Code closed takes nothing more, and its task ends.
                if frames
                    .send(Bytes::from_static(b": open\n\n"))
                    .await
                    .is_err()
                {
                    break;
                }
            }
        });
        let body = StreamBody::new(futures_util::stream::unfold(
            stream,
            |mut stream| async move {
                stream
                    .recv()
                    .await
                    .map(|bytes| (Ok::<_, Infallible>(Frame::data(bytes)), stream))
            },
        ));
        Response::builder()
            .status(StatusCode::OK)
            .header("content-type", "text/event-stream")
            .header("cache-control", "no-cache")
            .body(BodyExt::boxed(body))
            .expect("an event stream response")
    }
}

type Body = BoxBody<Bytes, Infallible>;

fn full(bytes: impl Into<Bytes>) -> Body {
    Full::new(bytes.into()).boxed()
}

/// A plain HTTP answer: a refusal before any JSON-RPC, or an empty acceptance.
fn status(code: StatusCode) -> Response<Body> {
    Response::builder()
        .status(code)
        .body(full(Bytes::new()))
        .expect("a status-only response")
}

fn refuse(code: StatusCode, reason: &'static str) -> Response<Body> {
    // Don't keep the connection alive by draining a body we didn't admit.
    Response::builder()
        .status(code)
        .header(hyper::header::CONNECTION, "close")
        .header(hyper::header::CONTENT_TYPE, "text/plain")
        .body(full(reason))
        .expect("a fixed HTTP refusal")
}

fn json_response(value: &Value) -> Response<Body> {
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "application/json")
        .body(full(value.to_string()))
        .expect("a JSON response")
}

fn rpc_result(id: &Value, result: Value) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "result": result})
}

fn rpc_error(id: &Value, code: i64, message: &str) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": message}})
}

/// JSON-RPC's error codes, as MCP uses them.
const PARSE_ERROR: i64 = -32700;
const INVALID_REQUEST: i64 = -32600;
const METHOD_NOT_FOUND: i64 = -32601;
const INVALID_PARAMS: i64 = -32602;
const INTERNAL_ERROR: i64 = -32603;

impl Server {
    /// Answer one HTTP request.
    pub async fn http(
        self: Arc<Self>,
        request: Request<Incoming>,
    ) -> Result<Response<Body>, Infallible> {
        let (parts, body) = request.into_parts();
        if parts.uri.path() != PATH {
            return Ok(refuse(StatusCode::NOT_FOUND, "mcp_path_not_found: path"));
        }
        // A browser page sends an Origin; Claude Code never does. Refused, so no page a
        // person opens can reach the server, whatever address it was made to resolve.
        if parts.headers.contains_key(hyper::header::ORIGIN) {
            return Ok(refuse(StatusCode::FORBIDDEN, "mcp_origin_refused: Origin"));
        }
        let mut tokens = parts.headers.get_all(TOKEN_HEADER).iter();
        let token = match (tokens.next(), tokens.next()) {
            (Some(token), None) => token.to_str().unwrap_or_default(),
            _ => "",
        };
        let Some(admitted) = self.admitted(token) else {
            // Not an answer an MCP client would take as a request to sign in.
            return Ok(refuse(
                StatusCode::FORBIDDEN,
                "mcp_token_refused: x-thalamus-session-token",
            ));
        };
        if parts.method == Method::GET {
            return Ok(admitted.event_stream());
        }
        if parts.method != Method::POST {
            // No session to end (DELETE): the server keeps none.
            let mut response = refuse(StatusCode::METHOD_NOT_ALLOWED, "mcp_method_refused: method");
            response.headers_mut().insert(
                hyper::header::ALLOW,
                hyper::header::HeaderValue::from_static("GET, POST"),
            );
            return Ok(response);
        }
        let body =
            match tokio::time::timeout(UPLOAD_DEADLINE, Limited::new(body, UPLOAD_LIMIT).collect())
                .await
            {
                Ok(Ok(body)) => body,
                Ok(Err(_)) => {
                    return Ok(refuse(
                        StatusCode::PAYLOAD_TOO_LARGE,
                        "mcp_upload_refused: body",
                    ))
                }
                Err(_) => {
                    return Ok(refuse(
                        StatusCode::REQUEST_TIMEOUT,
                        "mcp_upload_timeout: body",
                    ))
                }
            };
        let message: Value = match serde_json::from_slice(&body.to_bytes()) {
            Ok(message) => message,
            Err(_) => {
                return Ok(json_response(&rpc_error(
                    &Value::Null,
                    PARSE_ERROR,
                    "parse error",
                )))
            }
        };
        Ok(admitted.message(message).await)
    }
}

/// The key Claude Code puts the model's id for a tool call under, in the call's `_meta`.
const TOOL_USE_ID: &str = "claudecode/toolUseId";

/// A call id the module's tool lane takes: what the lane checks the ids it is handed for.
fn well_formed(id: &&str) -> bool {
    !id.is_empty() && id.len() <= 256 && !id.chars().any(char::is_control)
}

fn initialize(params: &Value) -> Value {
    // The revision Claude Code asks for when the server speaks it; otherwise the newest the
    // server speaks, which the client then accepts or refuses.
    let version = params["protocolVersion"]
        .as_str()
        .filter(|version| PROTOCOL_VERSIONS.contains(version))
        .unwrap_or(PROTOCOL_VERSIONS[0]);
    json!({
        "protocolVersion": version,
        // The session's tools can change while its process runs (`Server::list_changed`).
        "capabilities": {"tools": {"listChanged": true}},
        "serverInfo": {"name": super::tool_names::SERVER, "version": env!("CARGO_PKG_VERSION")},
    })
}

/// A plan tool as MCP lists it: the plan's name, description and schema.
pub(super) fn listed(tool: &Value) -> Option<Value> {
    let name = tool["name"].as_str().filter(|name| !name.is_empty())?;
    let mut schema = tool
        .get("input_schema")
        .filter(|schema| schema.is_object())
        .cloned()
        .unwrap_or_else(|| json!({"type": "object", "properties": {}}));
    // Only catalog tools have a schema digest; leave caller-authored submit_result alone.
    if tool["schema_digest"].is_string()
        && schema["type"] == "object"
        && schema.get("properties").is_none()
    {
        schema["properties"] = json!({});
    }
    let listed = json!({
        "name": name,
        "description": tool["description"].as_str().unwrap_or_default(),
        "inputSchema": schema,
        "_meta": {"anthropic/maxResultSizeChars": RESULT_CHARS},
    });
    #[cfg(test)]
    let mut listed = listed;
    #[cfg(test)]
    if tool["test_read_only"] == true {
        listed["annotations"] = json!({"readOnlyHint": true});
    }
    Some(listed)
}

/// Append what Claude Code is about to be answered for a call to the file that
/// `THALAMUS_TEST_MCP_ANSWERS` names, one JSON object per line. The conformance kit
/// compares it with what the model then reads, as Claude Code puts words of its own in
/// place of an empty answer.
#[cfg(feature = "test-support")]
fn record_answer(session: &str, call: &Value, content: &Value) {
    use std::io::Write;
    let Some(path) = std::env::var_os("THALAMUS_TEST_MCP_ANSWERS") else {
        return;
    };
    let line = json!({"session": session, "tool_use_id": call, "content": content});
    let written = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .and_then(|mut file| file.write_all(format!("{line}\n").as_bytes()));
    if let Err(error) = written {
        tracing::warn!(target: "claude_code", %error, "a tool answer could not be recorded");
    }
}

/// One JSON-RPC message as a server-sent event.
fn event(message: &Value) -> Bytes {
    Bytes::from(format!("event: message\ndata: {message}\n\n"))
}

/// How a running call's stream ends.
enum End {
    /// Claude Code cancelled the call, or its session was released: nothing is sent.
    Stopped,
    /// The call's own deadline passed: answer Claude Code before asking the lane to stop.
    Bound,
    /// The lane answered.
    Settled(Value),
}

enum PreparedCall {
    Stopped,
    Answer(Value),
    Dispatch {
        call: Value,
        new_key: Option<String>,
        tool: Value,
    },
}

/// A call from its request to its answer, as [`PlanTools`] is told of it.
struct Open(Arc<dyn PlanTools>);

impl Open {
    fn new(tools: Arc<dyn PlanTools>) -> Self {
        tools.call_opened();
        Self(tools)
    }
}

impl Drop for Open {
    fn drop(&mut self) {
        self.0.call_answered();
    }
}

type Step =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<Value, &'static str>> + Send>>;

/// When the server was asked to run each call, by the call's `tool_use` id, for the tests
/// that measure it against when Claude Code writes the answer that made the call.
#[cfg(test)]
pub(crate) static DISPATCH_TIMES: Mutex<Vec<(String, std::time::SystemTime)>> =
    Mutex::new(Vec::new());

#[cfg(test)]
pub(crate) static STRUCTURED_REPLY_HOLDS: Mutex<
    std::collections::BTreeMap<String, Arc<tokio::sync::Notify>>,
> = Mutex::new(std::collections::BTreeMap::new());

#[cfg(test)]
pub(crate) static READ_ONLY_LISTINGS: Mutex<std::collections::BTreeSet<String>> =
    Mutex::new(std::collections::BTreeSet::new());

/// Numbers the calls the server runs, so a call that ends removes its own entry and never
/// one a later call made under the same request id.
static CALLS: AtomicU64 = AtomicU64::new(0);

impl Admitted {
    /// Answer one JSON-RPC message.
    async fn message(self: Arc<Self>, message: Value) -> Response<Body> {
        let Some(object) = message.as_object() else {
            // A batch, which no revision the server speaks sends, or not a message at all.
            return json_response(&rpc_error(
                &Value::Null,
                INVALID_REQUEST,
                "one JSON-RPC message per request",
            ));
        };
        let id = object.get("id").cloned();
        if object.get("jsonrpc") != Some(&json!("2.0")) {
            return json_response(&rpc_error(
                &id.unwrap_or(Value::Null),
                INVALID_REQUEST,
                "not a JSON-RPC 2.0 message",
            ));
        }
        let Some(method) = object.get("method").and_then(Value::as_str) else {
            // An answer to a request of the server's own; it sends none.
            return status(StatusCode::ACCEPTED);
        };
        let params = object.get("params").cloned().unwrap_or(Value::Null);
        let Some(id) = id else {
            self.notification(method, &params);
            return status(StatusCode::ACCEPTED);
        };
        if !(id.is_string() || id.is_u64() || id.is_i64()) {
            return json_response(&rpc_error(
                &Value::Null,
                INVALID_REQUEST,
                "a request id is a string or an integer",
            ));
        }
        match method {
            "initialize" => {
                self.initialized.fetch_add(1, Ordering::AcqRel);
                json_response(&rpc_result(&id, initialize(&params)))
            }
            "ping" => json_response(&rpc_result(&id, json!({}))),
            "tools/list" => match self.tools.list().await {
                Ok(tools) => {
                    #[cfg(test)]
                    if *self.list_hold.held.borrow() {
                        self.list_hold.waiting.fetch_add(1, Ordering::AcqRel);
                        let _ = self
                            .list_hold
                            .held
                            .subscribe()
                            .wait_for(|held| !*held)
                            .await;
                    }
                    let tools: Vec<Value> = tools.iter().filter_map(listed).collect();
                    let answer = json_response(&rpc_result(&id, json!({"tools": tools})));
                    *self.last_listed.lock().unwrap_or_else(|p| p.into_inner()) =
                        Some(tokio::time::Instant::now());
                    self.listed.send_modify(|count| *count += 1);
                    answer
                }
                Err(reason) => {
                    tracing::warn!(target: "claude_code", session = %self.session, %reason,
                        "a Claude Code session's plan tools could not be listed");
                    json_response(&rpc_error(&id, INTERNAL_ERROR, reason))
                }
            },
            "tools/call" => self.call(id, &params).await,
            // `server/discover` among them: Claude Code then speaks an earlier revision.
            _ => json_response(&rpc_error(&id, METHOD_NOT_FOUND, "method not found")),
        }
    }

    fn notification(&self, method: &str, params: &Value) {
        // Claude Code stopped waiting for a call (the person interrupted the turn, or its
        // own limit passed): the call is stopped in the lane too.
        if method == "notifications/cancelled" {
            if let Some(id) = params.get("requestId") {
                self.stop(&id.to_string());
            }
        }
    }

    /// Start a tool call and answer its stream.
    async fn call(self: Arc<Self>, id: Value, params: &Value) -> Response<Body> {
        let Some(name) = params["name"].as_str().filter(|name| !name.is_empty()) else {
            return json_response(&rpc_error(
                &id,
                INVALID_PARAMS,
                "a tool call names its tool",
            ));
        };
        let args = match params.get("arguments") {
            None | Some(Value::Null) => json!({}),
            Some(args) if args.is_object() => args.clone(),
            Some(_) => {
                return json_response(&rpc_error(
                    &id,
                    INVALID_PARAMS,
                    "a tool's arguments are an object",
                ))
            }
        };
        let meta = &params["_meta"];
        let progress = meta
            .get("progressToken")
            .filter(|token| token.is_string() || token.is_u64() || token.is_i64())
            .cloned();
        let open = Open::new(self.tools.clone());
        // Validate the model call id before registering the JSON-RPC call.
        let Some(call_id) = self
            .tools
            .native_call_id(params)
            .await
            .filter(|id| well_formed(&id.as_str()))
        else {
            return json_response(&rpc_result(&id, reply::refusal("unattributable_tool_call")));
        };
        #[cfg(test)]
        DISPATCH_TIMES
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .push((call_id.clone(), std::time::SystemTime::now()));
        let Some((registration, mut stopped)) = self.register(&id) else {
            return status(StatusCode::FORBIDDEN);
        };
        let prepared = tokio::select! {
            biased;
            _ = &mut stopped => return status(StatusCode::ACCEPTED),
            prepared = self.prepare_call(&registration, &call_id, name, args) => prepared,
        };
        let (call, new_key, tool) = match prepared {
            Ok(PreparedCall::Dispatch {
                call,
                new_key,
                tool,
            }) => (call, new_key, tool),
            _ if !registration.begin() => return status(StatusCode::ACCEPTED),
            Ok(PreparedCall::Stopped) => return status(StatusCode::ACCEPTED),
            Ok(PreparedCall::Answer(answer)) => {
                return json_response(&rpc_result(&id, reply::result(&answer, &Value::Null)));
            }
            Err(reason) => return json_response(&rpc_result(&id, reply::refusal(reason))),
        };
        let bound = reply::bound(&tool, &call["args"]);
        let (frames, stream) = tokio::sync::mpsc::channel::<Bytes>(8);
        #[cfg(test)]
        let runs = self.runs.clone();
        let _running = tokio::spawn(self.run(
            registration,
            id,
            call,
            tool,
            bound,
            progress,
            frames,
            stopped,
            new_key,
            open,
        ));
        #[cfg(test)]
        runs.lock()
            .unwrap_or_else(|p| p.into_inner())
            .push(_running.abort_handle());
        let body = StreamBody::new(futures_util::stream::unfold(
            stream,
            |mut stream| async move {
                stream
                    .recv()
                    .await
                    .map(|bytes| (Ok::<_, Infallible>(Frame::data(bytes)), stream))
            },
        ));
        Response::builder()
            .status(StatusCode::OK)
            .header("content-type", "text/event-stream")
            .header("cache-control", "no-cache")
            .body(BodyExt::boxed(body))
            .expect("an event stream response")
    }

    async fn prepare_call(
        &self,
        registration: &Registration,
        call_id: &str,
        name: &str,
        args: Value,
    ) -> Result<PreparedCall, &'static str> {
        // The call's key comes first: a call that already has a record is answered from
        // it whatever the plan says now, and one whose key can't be told runs nowhere.
        let keyed = self.tools.key(call_id).await?;
        if !registration.begin() {
            return Ok(PreparedCall::Stopped);
        }
        let mut call = json!({"call_id": call_id, "tool": name, "args": args});
        let new_key = if let Some(key) = keyed.key {
            call["call_key"] = json!(key);
            (!keyed.recorded).then_some(key)
        } else {
            None
        };
        if let Some(answer) = self.tools.structured(&call).await? {
            #[cfg(test)]
            {
                let release = STRUCTURED_REPLY_HOLDS.lock().unwrap().remove(call_id);
                if let Some(release) = release {
                    release.notified().await;
                }
            }
            return Ok(PreparedCall::Answer(answer));
        }
        if let Some(key) = &new_key {
            self.tools.check_new_dispatch(key)?;
        }
        // No new call runs unless the session's tool list includes its tool. The tool
        // definition also says how long the call may run.
        let tool = match self.tools.list().await {
            Ok(tools) => tools.into_iter().find(|tool| tool["name"] == name),
            Err(_) if keyed.recorded => None,
            Err(reason) => return Err(reason),
        };
        let tool = match tool {
            Some(tool) => tool,
            // A recorded call of a tool the plan no longer offers is still answered from
            // its record, within the default timeout.
            None if keyed.recorded => json!({"name": name}),
            None => {
                let reason = self
                    .tools
                    .mid_run_removal_reason(name)?
                    .ok_or(TOOL_NOT_SELECTED)?;
                return Ok(PreparedCall::Answer(json!({
                    "accepted": false,
                    "code": TOOL_NOT_SELECTED,
                    "reason": reason,
                })));
            }
        };
        Ok(PreparedCall::Dispatch {
            call,
            new_key,
            tool,
        })
    }

    fn step(&self, step: CallStep, call: &Value) -> Step {
        let tools = self.tools.clone();
        let call = call.clone();
        Box::pin(async move { tools.step(step, &call).await })
    }

    /// Run one call to its end, writing its stream to `frames` while Claude Code reads
    /// it. A stream that closes doesn't end the call: it runs on, its answer is recorded,
    /// and a repeat of its key is answered that.
    #[allow(clippy::too_many_arguments)]
    async fn run(
        self: Arc<Self>,
        registration: Registration,
        id: Value,
        call: Value,
        tool: Value,
        bound: Duration,
        progress: Option<Value>,
        frames: tokio::sync::mpsc::Sender<Bytes>,
        mut stopped: tokio::sync::oneshot::Receiver<()>,
        new_key: Option<String>,
        // Dropped once the answer is in the stream.
        _open: Open,
    ) {
        if !registration.begin() {
            return;
        }
        if let Some(key) = &new_key {
            self.tools.dispatched(key);
        }
        // The stream's first bytes go out at once: Claude Code gives a request a minute to
        // its first byte.
        let _ = frames.try_send(Bytes::from_static(b": running\n\n"));
        let deadline = tokio::time::Instant::now() + bound;
        let mut until = deadline;
        // A call its provider holds waits for as long as that takes: a person may still
        // have to approve it.
        let mut held = false;
        let every = keepalive();
        let mut ticks = tokio::time::interval_at(tokio::time::Instant::now() + every, every);
        let mut sent = 0u64;
        let mut step = self.step(CallStep::Start, &call);
        let keyed = call["call_key"].is_string();
        let mut may_have_run = keyed && new_key.is_none();
        // Whether the call is waiting to be started again because its provider was
        // unreachable: nothing of it was sent or recorded. A start already under way may
        // have sent it, so this turns false when the start begins.
        let recovering = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let end = loop {
            tokio::select! {
                biased;
                _ = &mut stopped => break End::Stopped,
                _ = tokio::time::sleep_until(until), if !held => {
                    let extended = deadline + self.tools.check_time(&call);
                    if extended <= tokio::time::Instant::now() {
                        break End::Bound;
                    }
                    until = extended;
                }
                reply = &mut step => match reply {
                    Ok(reply) if reply["pending"] == true => {
                        may_have_run = keyed;
                        held |= reply["held"] == true;
                        step = self.step(CallStep::Wait, &call);
                    }
                    Ok(reply) if may_have_run && reply["reason"] == "unknown_call" => {
                        break End::Settled(reply::lost_lane("unknown_call"));
                    }
                    Ok(reply) => break End::Settled(reply),
                    Err(reason @ ("shim_unavailable" | "session_missing")) if may_have_run => {
                        break End::Settled(reply::lost_lane(reason));
                    }
                    // Nothing was sent or recorded for the call: start it again shortly.
                    Err(crate::runner::steps::RECOVERING) if keyed => {
                        recovering.store(true, Ordering::SeqCst);
                        let (tools, call) = (self.tools.clone(), call.clone());
                        let waiting = recovering.clone();
                        step = Box::pin(async move {
                            tokio::time::sleep(RECOVERING_RETRY).await;
                            waiting.store(false, Ordering::SeqCst);
                            tools.step(CallStep::Start, &call).await
                        });
                    }
                    Err(reason) => break End::Settled(json!({"accepted": false, "reason": reason})),
                },
                _ = ticks.tick() => {
                    // Claude Code counts a progress notification as the call being alive;
                    // without a progress token, a comment at least keeps the stream moving.
                    // Progress may be dropped. Keep one slot for the final answer and
                    // never let a stalled reader stop polling cancellation or the deadline.
                    if frames.capacity() <= 1 {
                        continue;
                    }
                    sent += 1;
                    let frame = match &progress {
                        Some(token) => event(&json!({"jsonrpc": "2.0", "method": "notifications/progress",
                            "params": {"progressToken": token, "progress": sent}})),
                        None => Bytes::from_static(b": running\n\n"),
                    };
                    let _ = frames.try_send(frame);
                }
            }
        };
        drop(step);
        drop(registration);
        match end {
            End::Stopped => {
                let _ = self.tools.step(CallStep::Stop, &call).await;
            }
            End::Bound => {
                let final_result = if recovering.load(Ordering::SeqCst) {
                    // The provider stayed unreachable for as long as the tool may take:
                    // the call never ran, and may be made again later.
                    reply::result(
                        &crate::head_tools::tools_unavailable(tool["module_id"].as_str()),
                        &tool,
                    )
                } else if keyed {
                    reply::result(&reply::lost_lane("deadline"), &tool)
                } else {
                    reply::refusal("deadline")
                };
                let _ = frames.try_send(event(&rpc_result(&id, final_result)));
                drop(frames);
                let _ = self.tools.step(CallStep::Stop, &call).await;
            }
            End::Settled(answer) => {
                let mut result = reply::result(&answer, &tool);
                // Nothing more goes into an answer that nobody reads: the call is asked for
                // again under its key, and is answered then.
                if answer["accepted"] != false && !frames.is_closed() {
                    result = self.tools.with_notes(&call, result).await;
                }
                #[cfg(feature = "test-support")]
                record_answer(&self.session, &call["call_id"], &result["content"]);
                let _ = frames.try_send(event(&rpc_result(&id, result)));
            }
        }
    }

    /// Forget a call that ended, unless its request id now names a later call.
    fn forget(&self, key: &str, number: u64) {
        let mut calls = self.calls.lock().unwrap_or_else(|p| p.into_inner());
        if calls
            .pending
            .get(key)
            .is_some_and(|(current, _)| *current == number)
        {
            calls.pending.remove(key);
        }
    }
}

/// The server's listener; dropping it stops serving.
pub struct Listener {
    task: tokio::task::JoinHandle<()>,
    /// The server's address, `http://127.0.0.1:<port>`, for [`config_for`].
    pub url: String,
}

impl Drop for Listener {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Serve `server` on a loopback port of the system's choosing.
pub async fn listen(server: Arc<Server>) -> Result<Listener, crate::Error> {
    let socket = Arc::new(tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).await?);
    let url = format!("http://{}", socket.local_addr()?);
    let task = tokio::spawn(serve(
        move || {
            let socket = socket.clone();
            async move { socket.accept().await.map(|(stream, _)| stream) }
        },
        server,
        MAX_CONNECTIONS,
    ));
    Ok(Listener { task, url })
}

/// Serve each connection `accept` yields. A connection that can't be accepted (the
/// module ran short of file descriptors, or a client reset before the accept) is logged
/// and the loop goes on after a short pause, as the gateway's does: ending it would
/// leave every Claude Code session without its plan tools until the module restarts.
async fn serve<A, F>(mut accept: A, server: Arc<Server>, max_connections: usize)
where
    A: FnMut() -> F,
    F: std::future::Future<Output = std::io::Result<tokio::net::TcpStream>>,
{
    let mut connections = tokio::task::JoinSet::new();
    let slots = Arc::new(tokio::sync::Semaphore::new(max_connections));
    loop {
        tokio::select! {
            accepted = accept() => {
                let stream = match accepted {
                    Ok(stream) => stream,
                    Err(error) => {
                        tracing::warn!(target: "claude_code", %error, "the MCP server could not accept a connection");
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        continue;
                    }
                };
                let Ok(slot) = slots.clone().try_acquire_owned() else {
                    // At capacity, close the new socket without starting HTTP work.
                    continue;
                };
                let server = server.clone();
                connections.spawn(async move {
                    let _slot = slot;
                    let service = hyper::service::service_fn(move |request| server.clone().http(request));
                    let _ = hyper::server::conn::http1::Builder::new()
                        .timer(hyper_util::rt::TokioTimer::new())
                        .header_read_timeout(HEADER_DEADLINE)
                        .serve_connection(hyper_util::rt::TokioIo::new(stream), service)
                        .await;
                });
            }
            _ = connections.join_next(), if !connections.is_empty() => {}
        }
    }
}

#[cfg(test)]
pub(crate) mod tests;
