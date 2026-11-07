//! The host of Claude Code sessions: one headless `claude` process per session, started
//! on the session's first delivery and again after it exits (with `--resume`), driven
//! over stream-json, with the session's history read from Claude Code's own session file.
//!
//! What the runner needs from a host maps onto Claude Code like this:
//!
//! - a delivery is a stdin `user` line whose `uuid` the host derives from the delivery's
//!   id, so the conversation row Claude Code writes for it can be found again, also after
//!   a module restart; a steer is the same line sent while a turn runs, which Claude Code
//!   folds into that turn;
//! - a delivery lands in the entry of the first model request that carried it, read from
//!   the request journal ([`super::journal`]), so a landing always means a model step took
//!   the prompt;
//! - run state comes from the stdout events: `system`/`init` opens a turn, `result` closes
//!   it and says how it ended, and `command_lifecycle` says which turn took which prompt;
//! - the session's entries are the messages of Claude Code's newest model request, handed
//!   to the runner as the journal records them, with no body kept by the runner.
//!
//! The process's model requests go to the module's gateway, and its tools come from the
//! module's MCP server; both are wired in by the module ([`ClaudeCodeHost::set_gateway`],
//! [`ClaudeCodeHost::set_tools`]), and the host answers the gateway which launch each
//! session's requests come from ([`super::gateway::GatewaySessions`]).
use super::journal::{Journal, JournalError};
use super::process::{self, Spec};
use super::stream::{self, Event, Progress};
use crate::management::SharedLedger;
use crate::runner::host::{Host, HostState, Launch, Launched, SteerHandoff, TurnEnding};
use crate::runner::store::harness_content::ContentLocator;
use crate::runner::Runner;
use async_trait::async_trait;
use serde_json::{json, value::RawValue, Value};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock, Weak};
use std::time::{Duration, Instant};
use thalamus_harness::{
    contract::{
        DeliverError, DeliveryId, HarnessIdentity, HostHandle, HostId, InterruptError, MessageId,
        NativeSessionId, SessionHandle, SessionId,
    },
    ledger::{DeliveryRequest, HostDeliveryMetadata, Receipt, ReceiptState},
    read_surface::{ReadError, Usage},
};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

/// The encoding recorded with a Claude Code landing: the receipt's message id is the id of
/// the entry (a message of a model request) that carried the delivery, and there is no
/// part id.
pub const ENTRY_ENCODING: &str = "claude-code-entry-v1";

/// How long a model request may go without its journal entry before the session's history
/// counts as unreadable. Claude Code writes the entry 0 to 133 ms after sending the request
/// (median 29 ms, over 196 measured requests), so this leaves room for a slow disk without
/// letting a missing journal pass unnoticed.
const JOURNAL_WAIT: Duration = Duration::from_secs(3);

/// How often a session's file is read while a turn runs, and for a while after one ends,
/// so the journal lines Claude Code writes after its last event are taken in promptly.
const BUSY_POLL: Duration = Duration::from_millis(200);
/// How often an idle session's file is looked at.
const IDLE_POLL: Duration = Duration::from_secs(2);
/// How long after a turn ends its session is still read at the busy rate.
const SETTLE: Duration = Duration::from_secs(4);

/// The reason a session's running turn ends with when its history can't be read from the
/// journal: the reason the runner gives a transcript it can't read.
const UNREADABLE: &str = "transcript_unreadable";

/// The module's MCP server for the sessions' plan tools, and the tool lane their calls
/// run in. The server serves each session the tool definitions the runner froze for it
/// (the session's surface), which the host also allows Claude Code to call.
#[derive(Clone)]
pub struct Tools {
    pub server: Arc<super::mcp::Server>,
    /// The server's address (its [`super::mcp::Listener`]'s).
    pub url: String,
    pub lane: Arc<super::mcp::ModuleLane>,
}

/// The stdin `uuid` of a delivery: derived from the delivery's id, so the conversation row
/// Claude Code writes for it is found again whoever asks, a restarted module included.
pub fn delivery_uuid(id: &DeliveryId) -> String {
    let digest = Sha256::digest(format!("claude-code delivery {}", id.0).as_bytes());
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    uuid::Builder::from_random_bytes(bytes)
        .into_uuid()
        .to_string()
}

/// One prompt handed to a session's process, as far as its stdout told.
struct Prompt {
    text: String,
    progress: Progress,
    /// The process the prompt was written to, by start count.
    generation: u64,
    /// How the turn that took the prompt ended, and that turn's number.
    ending: Option<(u64, TurnEnding)>,
}

#[derive(Default)]
struct State {
    busy: bool,
    alive: bool,
    /// How many times a process was started for the session.
    generation: u64,
    /// How many turns ended.
    turns: u64,
    prompts: HashMap<String, Prompt>,
    /// Something happened that may have changed the session file.
    dirty: bool,
    /// Read the file at the busy rate until then.
    settle_until: Option<Instant>,
    /// The journal couldn't be read; the session's running turn was told so.
    stuck: bool,
}

/// The running process's input and the authority to signal it.
struct Live {
    stdin: tokio::process::ChildStdin,
    group: thalamus_harness::process_identity::OwnedProcessGroup,
    exited: tokio::sync::watch::Receiver<bool>,
}

struct Session {
    reference: String,
    id: uuid::Uuid,
    project: PathBuf,
    model: String,
    folder: PathBuf,
    file: PathBuf,
    /// The secret the running process was launched with, which its model requests carry.
    launch_secret: Mutex<Option<super::gateway::LaunchSecret>>,
    state: Mutex<State>,
    process: tokio::sync::Mutex<Option<Live>>,
    journal: tokio::sync::Mutex<Journal>,
    /// One pass over the session file at a time.
    syncing: tokio::sync::Mutex<()>,
    wake: tokio::sync::Notify,
    closed: AtomicBool,
}

impl Session {
    fn handle(&self) -> SessionId {
        SessionId(self.id.to_string())
    }

    fn mark(&self, change: impl FnOnce(&mut State)) {
        {
            let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
            change(&mut state);
            state.dirty = true;
        }
        self.wake.notify_one();
    }

    /// Have the follower's next timed pass read the file again, without waking it now.
    /// A pass that couldn't finish uses this: waking the follower from within its own
    /// pass would start the next pass at once, so a store that stays busy, or a request
    /// not yet whole in the file, would be retried in a tight loop instead of at the
    /// follower's pace.
    fn retry_later(&self) {
        self.state.lock().unwrap_or_else(|p| p.into_inner()).dirty = true;
    }
}

pub struct ClaudeCodeHost {
    config: super::Config,
    folder: PathBuf,
    ledger: SharedLedger,
    gateway: RwLock<Option<String>>,
    tools: RwLock<Option<Tools>>,
    runner: OnceLock<Weak<Runner>>,
    version_checked: tokio::sync::Mutex<bool>,
    sessions: Mutex<HashMap<String, Arc<Session>>>,
    me: Weak<Self>,
}

impl ClaudeCodeHost {
    /// A host keeping its sessions' private folders under `<root>/claude-code`.
    pub fn new(ledger: SharedLedger, config: super::Config, root: &std::path::Path) -> Arc<Self> {
        Arc::new_cyclic(|me| Self {
            config,
            folder: root.join("claude-code"),
            ledger,
            gateway: RwLock::new(None),
            tools: RwLock::new(None),
            runner: OnceLock::new(),
            version_checked: tokio::sync::Mutex::new(false),
            sessions: Mutex::new(HashMap::new()),
            me: me.clone(),
        })
    }

    /// The runner this host reports to.
    pub fn attach_runner(&self, runner: &Arc<Runner>) {
        let _ = self.runner.set(Arc::downgrade(runner));
    }

    /// The loopback address of the module's gateway (`Gateway::base_url`), which every
    /// model request of every session goes to. No process starts before it is known.
    pub fn set_gateway(&self, url: impl Into<String>) {
        *self.gateway.write().unwrap_or_else(|p| p.into_inner()) = Some(url.into());
    }

    /// The module's MCP server for the sessions' plan tools. No process starts before
    /// it is known.
    pub fn set_tools(&self, tools: Tools) {
        *self.tools.write().unwrap_or_else(|p| p.into_inner()) = Some(tools);
    }

    /// The runner session hosted as Claude Code session `session_id` (the id Claude Code
    /// sends in `x-claude-code-session-id`), if this host hosts it.
    pub fn hosted(&self, session_id: &str) -> Option<String> {
        self.sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .find(|session| session.id.to_string() == session_id)
            .map(|session| session.reference.clone())
    }

    /// Stop every session's process and forget the sessions, as the module does when it
    /// stops: each session resumes from its file when the next module relaunches it.
    pub async fn shutdown(&self) {
        let sessions: Vec<Arc<Session>> = self
            .sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .drain()
            .map(|(_, session)| session)
            .collect();
        for session in sessions {
            session.closed.store(true, Ordering::SeqCst);
            session.wake.notify_one();
            Self::stop_process(&session).await;
        }
    }

    fn runner(&self) -> Option<Arc<Runner>> {
        self.runner.get().and_then(Weak::upgrade)
    }

    fn session(&self, key: &str) -> Option<Arc<Session>> {
        self.sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(key)
            .cloned()
    }

    /// `key`'s session, when it is the one named `session`.
    fn matching(&self, key: &str, session: &SessionId) -> Option<Arc<Session>> {
        self.session(key).filter(|found| found.handle() == *session)
    }

    async fn checked_version(&self) -> Result<(), String> {
        let mut checked = self.version_checked.lock().await;
        if !*checked {
            process::check_version(&self.config.executable, &self.folder.join("version-check"))
                .await?;
            *checked = true;
        }
        Ok(())
    }

    /// Start `session`'s process unless one runs. A process that exited is replaced, with
    /// `--resume` once Claude Code has written the session file; prompts handed to it that
    /// it never took are handed to the new one.
    async fn ensure_running(&self, session: &Arc<Session>) -> Result<(), String> {
        let mut process = session.process.lock().await;
        if process.as_ref().is_some_and(|live| !*live.exited.borrow()) {
            return Ok(());
        }
        let gateway = self
            .gateway
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
            .ok_or("the gateway isn't running")?;
        let tools = self
            .tools
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
            .ok_or("the MCP server isn't running")?;
        let host: Arc<dyn Host> = self.me.upgrade().ok_or("the host is shutting down")?;
        self.checked_version().await?;
        // The plan's system text and tools, as the runner froze them for the session.
        let surface = self
            .runner()
            .ok_or("the runner isn't attached")?
            .surface_on_record(&session.reference)
            .map_err(|refusal| refusal.message)?;
        let spec = Spec {
            executable: self.config.executable.clone(),
            folder: session.folder.clone(),
            project: session.project.clone(),
            session: session.id,
            resume: session.file.exists(),
            model: session.model.clone(),
            system: surface["system_text"]
                .as_str()
                .unwrap_or_default()
                .to_owned(),
            mcp_config: {
                // The session's token is admitted before Claude Code can ask for its tools.
                let claude_session = session.id.to_string();
                let token = tools.server.admit(
                    &claude_session,
                    tools
                        .lane
                        .session(&session.reference, &claude_session, host),
                );
                super::mcp::config_for(&tools.url, &token)
            },
            allowed_tools: surface["tools"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|tool| tool["name"].as_str())
                .map(super::tool_names::claude_name)
                .collect(),
            plugin: self.config.plugin.clone(),
            gateway,
            launch_secret: String::new(),
        };
        // A new secret for each launch: requests carrying an earlier one are refused.
        let secret = super::gateway::LaunchSecret::generate();
        let spec = Spec {
            launch_secret: secret.expose().to_owned(),
            ..spec
        };
        *session
            .launch_secret
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = Some(secret);
        let started = match process::start(&spec) {
            Ok(started) => started,
            Err(error) => {
                tools.server.release(&session.id.to_string());
                return Err(error);
            }
        };
        let generation = {
            let mut state = session.state.lock().unwrap_or_else(|p| p.into_inner());
            state.generation += 1;
            state.alive = true;
            state.busy = false;
            state.generation
        };
        tracing::info!(target: "claude_code", session = %session.reference, id = %session.id, resume = spec.resume, generation, "started Claude Code");
        let (exited_tx, exited) = tokio::sync::watch::channel(false);
        tokio::spawn(read_events(
            Arc::downgrade(session),
            started.stdout,
            generation,
        ));
        tokio::spawn(wait_for_exit(
            Arc::downgrade(session),
            started.child,
            generation,
            exited_tx,
            tools.server.clone(),
        ));
        let mut live = Live {
            stdin: started.stdin,
            group: started.group,
            exited,
        };
        // Prompts an earlier process was handed but never took (it exited first) go to
        // this one; Claude Code wrote nothing for them, so nothing is sent twice.
        let lost: Vec<(String, String)> = {
            let mut state = session.state.lock().unwrap_or_else(|p| p.into_inner());
            state
                .prompts
                .iter_mut()
                .filter(|(_, prompt)| {
                    prompt.progress == Progress::Queued && prompt.generation < generation
                })
                .map(|(uuid, prompt)| {
                    prompt.generation = generation;
                    (uuid.clone(), prompt.text.clone())
                })
                .collect()
        };
        for (uuid, text) in lost {
            write_line(&mut live.stdin, &stream::prompt_line(&uuid, &text)).await?;
        }
        *process = Some(live);
        Ok(())
    }

    /// Stop `session`'s process: close its input, which ends a headless Claude Code, then
    /// signal its group politely and at last by force.
    async fn stop_process(session: &Session) {
        let Some(live) = session.process.lock().await.take() else {
            return;
        };
        let Live {
            stdin,
            group,
            mut exited,
        } = live;
        drop(stdin);
        for signal in [None, Some(libc::SIGTERM), Some(libc::SIGKILL)] {
            if let Some(signal) = signal {
                process::signal(&group, signal);
            }
            let gone = tokio::time::timeout(process::STOP_GRACE, exited.wait_for(|done| *done));
            if gone.await.is_ok() {
                return;
            }
        }
        tracing::warn!(target: "claude_code", session = %session.reference, "Claude Code didn't exit after SIGKILL");
    }

    fn detach(&self, key: &str, session: &SessionId) -> Option<Arc<Session>> {
        let mut sessions = self.sessions.lock().unwrap_or_else(|p| p.into_inner());
        if !sessions
            .get(key)
            .is_some_and(|found| found.handle() == *session)
        {
            return None;
        }
        let found = sessions.remove(key)?;
        found.closed.store(true, Ordering::SeqCst);
        found.wake.notify_one();
        Some(found)
    }

    /// Bring the runner up to date with `session`'s file: land the deliveries a model
    /// request carried, and hand over the entries it doesn't hold yet. A journal that
    /// can't be read, or a request whose journal entry doesn't come, holds up the
    /// session's running turn as unreadable (the journal is never guessed around); a later
    /// pass that reads it again lifts that.
    async fn sync(&self, session: &Arc<Session>) {
        let Some(runner) = self.runner() else {
            return;
        };
        let _pass = session.syncing.lock().await;
        let (busy, dirty) = {
            let mut state = session.state.lock().unwrap_or_else(|p| p.into_inner());
            (state.busy, std::mem::take(&mut state.dirty))
        };
        let mut journal = session.journal.lock().await;
        let grew = match journal.refresh() {
            Ok(grew) => grew,
            Err(error) => return self.hold_up(&runner, session, &error.to_string()),
        };
        // Checked on every pass, file grown or not: a journal entry that never comes is
        // noticed by time alone.
        let late = journal.unjournalled(JOURNAL_WAIT);
        if !late.is_empty() {
            return self.hold_up(
                &runner,
                session,
                &format!("model requests {late:?} have no journal entry"),
            );
        }
        if !grew && !dirty {
            return;
        }
        let entries = match journal.entries(!busy) {
            Ok(entries) => entries,
            Err(JournalError::Unresolved(detail)) if busy => {
                // A request whose messages aren't all in the file yet: Claude Code writes
                // them around the request, so the next pass reads it.
                tracing::debug!(target: "claude_code", session = %session.reference, %detail, "a request isn't complete in the file yet");
                session.retry_later();
                return;
            }
            Err(error) => return self.hold_up(&runner, session, &error.to_string()),
        };
        if let Err(error) = self.land(&journal, session) {
            tracing::warn!(target: "claude_code", session = %session.reference, %error, "a landing couldn't be recorded; the next pass tries again");
            session.retry_later();
        }
        let stored = match runner.stored_mids(&session.reference) {
            Ok(stored) => stored,
            Err(error) => {
                tracing::warn!(target: "claude_code", session = %session.reference, %error, "the runner's entries couldn't be read");
                return;
            }
        };
        let common = stored
            .iter()
            .zip(&entries)
            .take_while(|(held, entry)| **held == entry.mid)
            .count();
        // Claude Code rewrote a message the runner holds: after an interrupt it merges the
        // stopped prompt with the record of the interruption into one message.
        let rewritten = common < stored.len() && common < entries.len();
        let held = if rewritten { common } else { stored.len() };
        let fresh: Vec<&super::journal::EntryRef> = entries.iter().skip(held).collect();
        let bodies = if fresh.is_empty() {
            HashMap::new()
        } else {
            let mids: Vec<&str> = fresh.iter().map(|entry| entry.mid.as_str()).collect();
            match journal.bodies(&mids) {
                Ok(bodies) => bodies,
                Err(error) => return self.hold_up(&runner, session, &error.to_string()),
            }
        };
        drop(journal);
        if rewritten {
            tracing::info!(target: "claude_code", session = %session.reference, kept = common, held = stored.len(), "Claude Code rewrote the newest messages; keeping the ones before");
            if let Err(error) = runner
                .keep_surviving_prefix(&session.reference, common)
                .await
            {
                tracing::warn!(target: "claude_code", session = %session.reference, %error, "the rewritten history wasn't taken in; the next pass tries again");
                session.retry_later();
                return;
            }
        }
        if !fresh.is_empty() {
            if let Err(error) = self.hand_over(&runner, session, &fresh, bodies).await {
                tracing::warn!(target: "claude_code", session = %session.reference, %error, "new messages weren't taken in; the next pass tries again");
                session.retry_later();
                return;
            }
        }
        self.release(&runner, session);
        runner.host_reported(&session.reference).await;
        runner.settle_held_starts(&session.reference);
    }

    /// Record the landing of every delivery handed to `session` that a model request has
    /// carried since.
    fn land(&self, journal: &Journal, session: &Session) -> Result<(), crate::Error> {
        let receipts: Vec<Receipt> = self
            .ledger
            .lock()
            .map_err(|_| "ledger mutex poisoned")?
            .session_receipts(&session.handle())?
            .into_iter()
            .filter(|receipt| receipt.state == ReceiptState::HandedToHost)
            .collect();
        for receipt in receipts {
            let id = &receipt.request.delivery_id;
            let Some(mid) = journal.landing(&delivery_uuid(id), &receipt.request.text)? else {
                continue;
            };
            self.ledger
                .lock()
                .map_err(|_| "ledger mutex poisoned")?
                .land_named(
                    id,
                    HostDeliveryMetadata {
                        encoding: ENTRY_ENCODING.into(),
                        message_id: MessageId(mid),
                        part_id: String::new(),
                    },
                    crate::now(),
                )?;
        }
        Ok(())
    }

    async fn hand_over(
        &self,
        runner: &Arc<Runner>,
        session: &Session,
        fresh: &[&super::journal::EntryRef],
        mut bodies: HashMap<String, Value>,
    ) -> Result<(), crate::Error> {
        use crate::bridge::shim_v4::{Batch, Message, WindowIngest};
        let lineage = runner
            .session(&session.reference)
            .map_err(|refusal| refusal.message)?
            .ok_or("the session isn't recorded")?
            .lineage;
        let mut messages = Vec::with_capacity(fresh.len());
        for entry in fresh {
            let body = bodies
                .remove(&entry.mid)
                .ok_or_else(|| format!("message {} isn't in the session file", entry.mid))?;
            messages.push(Message {
                mid: entry.mid.clone(),
                live: false,
                point_read: false,
                tag_rendered: None,
                digest: crate::runner::store::transcript::digest(&body),
                edit: None,
                tags: Vec::new(),
                message: body,
            });
        }
        runner
            .batch(
                &session.reference,
                Batch {
                    lineage,
                    base: None,
                    messages,
                    steps: Vec::new(),
                    refusal: None,
                    resync: None,
                },
            )
            .await?;
        Ok(())
    }

    /// The session's history can't be read: its running turn ends as one whose transcript
    /// the runner can't read, once Claude Code stops.
    fn hold_up(&self, runner: &Runner, session: &Session, reason: &str) {
        let first = {
            let mut state = session.state.lock().unwrap_or_else(|p| p.into_inner());
            !std::mem::replace(&mut state.stuck, true)
        };
        if first {
            tracing::error!(target: "claude_code", session = %session.reference, file = %session.file.display(), reason, "the session file's request journal can't be read; failing the running turn");
        }
        if runner.step_refusal(&session.reference).is_none() {
            runner.refuse_step(&session.reference, UNREADABLE);
        }
        // Keep reading: a journal that comes back lifts this.
        session.mark(|_| {});
    }

    /// Lift [`Self::hold_up`] once the journal reads again.
    fn release(&self, runner: &Runner, session: &Session) {
        let was = {
            let mut state = session.state.lock().unwrap_or_else(|p| p.into_inner());
            std::mem::replace(&mut state.stuck, false)
        };
        if was
            && runner
                .step_refusal(&session.reference)
                .is_some_and(|refusal| refusal.reason == UNREADABLE)
        {
            tracing::info!(target: "claude_code", session = %session.reference, "the session file's request journal reads again");
            runner.set_step_refusal(&session.reference, None);
        }
    }

    async fn write(&self, session: &Arc<Session>, line: &str) -> Result<(), String> {
        let mut process = session.process.lock().await;
        let live = process.as_mut().ok_or("Claude Code isn't running")?;
        write_line(&mut live.stdin, line).await
    }
}

async fn write_line(stdin: &mut tokio::process::ChildStdin, line: &str) -> Result<(), String> {
    stdin
        .write_all(format!("{line}\n").as_bytes())
        .await
        .map_err(|error| format!("writing to Claude Code: {error}"))?;
    stdin
        .flush()
        .await
        .map_err(|error| format!("writing to Claude Code: {error}"))
}

/// Follow a process's stdout: turns opening and closing, and each prompt's progress.
async fn read_events(session: Weak<Session>, stdout: tokio::process::ChildStdout, generation: u64) {
    let mut lines = tokio::io::BufReader::new(stdout).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        let Some(session) = session.upgrade() else {
            return;
        };
        let Some(event) = stream::event(&line) else {
            continue;
        };
        tracing::debug!(target: "claude_code", session = %session.reference, ?event, "Claude Code event");
        session.mark(|state| apply(state, generation, event));
    }
}

/// What one stdout event of the process started `generation`-th says about the session.
fn apply(state: &mut State, generation: u64, event: Event) {
    if state.generation != generation {
        return;
    }
    match event {
        Event::TurnStarted => state.busy = true,
        Event::TurnEnded(ending) => {
            state.turns += 1;
            let turn = state.turns;
            // Every prompt the turn took (folded in as a steer or not) ended with it.
            for prompt in state.prompts.values_mut() {
                if prompt.progress != Progress::Queued && prompt.ending.is_none() {
                    prompt.ending = Some((turn, ending.clone()));
                }
            }
            state.busy = false;
            state.settle_until = Some(Instant::now() + SETTLE);
        }
        Event::Prompt { uuid, progress } => {
            if let Some(prompt) = state.prompts.get_mut(&uuid) {
                // Progress only moves forward; a late `started` never undoes an end.
                if !matches!(prompt.progress, Progress::Completed | Progress::Cancelled) {
                    prompt.progress = progress;
                }
            }
        }
        Event::Message | Event::Other => {}
    }
}

/// Wait for a process to exit and reap it. A turn still running when it exits ended
/// without its answer.
async fn wait_for_exit(
    session: Weak<Session>,
    mut child: thalamus_harness::process_identity::OwnedAsyncChild,
    generation: u64,
    exited: tokio::sync::watch::Sender<bool>,
    tools: Arc<super::mcp::Server>,
) {
    let status = child.wait().await;
    let _ = exited.send(true);
    let Some(session) = session.upgrade() else {
        return;
    };
    // The process's MCP token and its secret go with it, unless a newer process already
    // took their place.
    let current = session
        .state
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .generation
        == generation;
    if current {
        tools.release(&session.id.to_string());
        session
            .launch_secret
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
    }
    tracing::info!(target: "claude_code", session = %session.reference, ?status, generation, "Claude Code exited");
    session.mark(|state| {
        if state.generation != generation {
            return;
        }
        state.alive = false;
        state.busy = false;
        state.turns += 1;
        let turn = state.turns;
        for prompt in state.prompts.values_mut() {
            if prompt.generation == generation
                && prompt.progress == Progress::Started
                && prompt.ending.is_none()
            {
                prompt.ending = Some((turn, TurnEnding::Interrupted));
            }
        }
        state.settle_until = Some(Instant::now() + SETTLE);
    });
}

/// For tests: how many passes each session's follower has made, by session id.
#[cfg(test)]
static FOLLOW_PASSES: Mutex<std::collections::BTreeMap<uuid::Uuid, u64>> =
    Mutex::new(std::collections::BTreeMap::new());

/// Read `session`'s file whenever something may have changed it, and at a steady pace,
/// until the session is detached.
async fn follow(host: Weak<ClaudeCodeHost>, session: Arc<Session>) {
    while !session.closed.load(Ordering::SeqCst) {
        #[cfg(test)]
        {
            *FOLLOW_PASSES.lock().unwrap().entry(session.id).or_default() += 1;
        }
        let fast = {
            let state = session.state.lock().unwrap_or_else(|p| p.into_inner());
            state.busy
                || state
                    .settle_until
                    .is_some_and(|until| until > Instant::now())
        };
        let pause = if fast { BUSY_POLL } else { IDLE_POLL };
        tokio::select! {
            _ = session.wake.notified() => {}
            _ = tokio::time::sleep(pause) => {}
        }
        if session.closed.load(Ordering::SeqCst) {
            return;
        }
        let Some(host) = host.upgrade() else {
            return;
        };
        // A timed pass needs no mark: `sync` reads what the file grew by, and does the
        // whole pass only when it grew or something marked the session.
        host.sync(&session).await;
    }
}

/// The gateway asks which hosted session a model request comes from, and routes its
/// account through the runner as the hosts' auth plugins do.
#[async_trait]
impl super::gateway::GatewaySessions for ClaudeCodeHost {
    fn session(&self, claude_session_id: &str) -> Option<super::gateway::HostedSession> {
        let sessions = self.sessions.lock().unwrap_or_else(|p| p.into_inner());
        let session = sessions
            .values()
            .find(|session| session.id.to_string() == claude_session_id)?;
        let secret = session
            .launch_secret
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()?;
        Some(super::gateway::HostedSession {
            session_ref: session.reference.clone(),
            launch_secret: secret,
        })
    }

    async fn account_for(
        &self,
        session_ref: &str,
        provider: &str,
        model: &str,
        hold_wait_max_s: u64,
    ) -> crate::routing::Admission {
        match self.runner() {
            Some(runner) => {
                runner
                    .admit_account(session_ref, provider, model, Some(hold_wait_max_s))
                    .await
            }
            // Without the runner there is no relay to routing, and no run either.
            None => crate::routing::Admission::NoRouter,
        }
    }

    async fn route_account(&self, session_ref: &str, request: Value) -> Value {
        match self.runner() {
            Some(runner) => runner.route_account(session_ref, &request).await,
            None => Value::Null,
        }
    }
}

fn refusal(code: &str, message: impl std::fmt::Display) -> Value {
    json!({"ok": false, "error": code, "message": message.to_string()})
}

#[async_trait]
impl Host for ClaudeCodeHost {
    /// Claude Code names a message only when a model request carries it, so a steer's
    /// ids can't be reserved: it goes to Claude Code as a delivery, which lands with the
    /// request that carried it.
    fn steer_handoff(&self) -> SteerHandoff {
        SteerHandoff::Delivered
    }

    /// A delivery lands in the model request that first carried it.
    fn landing_proves_step(&self) -> bool {
        true
    }

    /// The plan's tools are served by the module's own MCP server, from the definitions
    /// the runner freezes for the session at admission (no second fetch), and its system
    /// text and tools reach Claude Code when the session's process starts. Mid-session
    /// plan changes are not served yet: Claude Code sessions don't declare the runner's
    /// plan-change capabilities.
    fn reinstalls_in_place(&self) -> bool {
        true
    }

    /// A Claude Code session's stored messages carry no finish reason, so each turn's end
    /// comes from Claude Code's own `result` line.
    fn reports_turn_endings(&self) -> bool {
        true
    }

    /// Model requests go to Anthropic, through the module's gateway.
    fn serves_provider(&self, provider: &str) -> bool {
        provider == "anthropic"
    }

    async fn catch_up(&self, key: &str, session: &SessionId) -> Result<(), crate::Error> {
        if let Some(found) = self.matching(key, session) {
            found.mark(|_| {});
            self.sync(&found).await;
        }
        Ok(())
    }

    async fn turn_ending(
        &self,
        key: &str,
        session: &SessionId,
        deliveries: &[DeliveryId],
        _latest_user: Option<&str>,
    ) -> Option<TurnEnding> {
        let found = self.matching(key, session)?;
        let state = found.state.lock().unwrap_or_else(|p| p.into_inner());
        // Deliveries this process was never handed (a steer still on its way, or one
        // handed to a process before a module restart) say nothing either way.
        let known: Vec<&Prompt> = deliveries
            .iter()
            .filter_map(|id| state.prompts.get(&delivery_uuid(id)))
            .collect();
        if known.is_empty() || known.iter().any(|prompt| prompt.ending.is_none()) {
            return None;
        }
        known
            .into_iter()
            .filter_map(|prompt| prompt.ending.as_ref())
            .max_by_key(|(turn, _)| *turn)
            .map(|(_, ending)| ending.clone())
    }

    /// Register the session; its process starts with its first delivery. A session the
    /// host never ran is checked against the pinned Claude Code first, so a wrong one is
    /// refused at admission; a relaunch (after a module restart) never fails on the
    /// process, which starts, or is refused, when the next send needs it.
    async fn launch(
        &self,
        key: &str,
        launch: &Launch,
        _stamp: Option<&subc_protocol::scope::ScopeStamp>,
    ) -> Result<Launched, Value> {
        let id = match &launch.native_id {
            Some(native) => native
                .0
                .parse::<uuid::Uuid>()
                .map_err(|_| refusal("invalid_open_reply", "the session id isn't a UUID"))?,
            None => launch.open_id,
        };
        let model = launch
            .model
            .as_ref()
            .map(|model| model.id.clone())
            .ok_or_else(|| {
                refusal(
                    "host_configuration_invalid",
                    "a Claude Code session needs a model",
                )
            })?;
        let project = std::fs::canonicalize(&launch.project_root)
            .map_err(|error| refusal("project_root_missing", error))?;
        let folder = self.folder.join("sessions").join(id.to_string());
        if !folder.exists() {
            self.checked_version()
                .await
                .map_err(|error| refusal("host_version_unsupported", error))?;
        }
        process::prepare_folder(&folder)
            .map_err(|error| refusal("host_configuration_invalid", error))?;
        let file = process::session_file(&folder, &project, id);
        let session = Arc::new(Session {
            reference: launch.session_ref.clone(),
            id,
            project,
            model,
            folder,
            file: file.clone(),
            launch_secret: Mutex::new(None),
            state: Mutex::new(State::default()),
            process: tokio::sync::Mutex::new(None),
            journal: tokio::sync::Mutex::new(Journal::new(&file)),
            syncing: tokio::sync::Mutex::new(()),
            wake: tokio::sync::Notify::new(),
            closed: AtomicBool::new(false),
        });
        let replaced = self
            .sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(key.to_owned(), session.clone());
        if let Some(replaced) = replaced {
            replaced.closed.store(true, Ordering::SeqCst);
            replaced.wake.notify_one();
            Self::stop_process(&replaced).await;
        }
        tokio::spawn(follow(self.me.clone(), session));
        let handle = SessionId(id.to_string());
        Ok(Launched {
            session: SessionHandle {
                native_id: NativeSessionId(handle.0.clone()),
                id: handle,
                host: HostHandle {
                    id: HostId(super::HARNESS.into()),
                    harness: HarnessIdentity::ClaudeCode,
                },
            },
            registrations: Vec::new(),
            model: launch.model.clone(),
            content: Some(ContentLocator::ClaudeCode {
                file,
                session: id.to_string(),
            }),
        })
    }

    async fn prepare_ids(
        &self,
        key: &str,
        request: DeliveryRequest,
    ) -> Result<Receipt, DeliverError> {
        self.matching(key, &request.session)
            .ok_or(DeliverError::SessionGone)?;
        self.ledger
            .lock()
            .map_err(|_| DeliverError::TransportUnavailable)?
            .accept(request, crate::now())
            .map(|admission| admission.receipt)
            .map_err(|_| DeliverError::TransportUnavailable)
    }

    /// Start the process if none runs, accept the delivery, record it as handed over,
    /// then write it to stdin. A process that can't start hands nothing over, and the
    /// runner offers the delivery again.
    async fn deliver(&self, key: &str, request: DeliveryRequest) -> Result<Receipt, DeliverError> {
        let session = self
            .matching(key, &request.session)
            .ok_or(DeliverError::SessionGone)?;
        if let Err(error) = self.ensure_running(&session).await {
            tracing::warn!(target: "claude_code", session = %session.reference, %error, "Claude Code couldn't be started for a delivery; it waits");
            return Err(DeliverError::TransportUnavailable);
        }
        let id = request.delivery_id.clone();
        let receipt = {
            let mut ledger = self
                .ledger
                .lock()
                .map_err(|_| DeliverError::TransportUnavailable)?;
            let receipt = ledger
                .accept(request.clone(), crate::now())
                .map_err(|_| DeliverError::TransportUnavailable)?
                .receipt;
            if receipt.state != ReceiptState::Accepted {
                return Ok(receipt);
            }
            ledger
                .transition(&id, ReceiptState::HandedToHost, crate::now())
                .map_err(|_| DeliverError::TransportUnavailable)?
        };
        let uuid = delivery_uuid(&id);
        session.mark(|state| {
            let generation = state.generation;
            state.prompts.insert(
                uuid.clone(),
                Prompt {
                    text: request.text.clone(),
                    progress: Progress::Queued,
                    generation,
                    ending: None,
                },
            );
        });
        match self
            .write(&session, &stream::prompt_line(&uuid, &request.text))
            .await
        {
            Ok(()) => Ok(receipt),
            Err(error) => {
                // The process went away under the write; a new one takes the prompt, as
                // one Claude Code never took (`ensure_running`).
                tracing::warn!(target: "claude_code", session = %session.reference, delivery = %id.0, %error, "a delivery's write failed; the next process takes it");
                Ok(receipt)
            }
        }
    }

    async fn interrupt(&self, key: &str, session: &SessionId) -> Result<(), InterruptError> {
        let found = self
            .matching(key, session)
            .ok_or(InterruptError::SessionGone)?;
        let running = {
            let state = found.state.lock().unwrap_or_else(|p| p.into_inner());
            state.alive && state.busy
        };
        if !running {
            tracing::info!(target: "claude_code", session = %found.reference, "no turn runs; nothing to interrupt");
            return Ok(());
        }
        let request = format!("interrupt-{}", uuid::Uuid::new_v4());
        tracing::info!(target: "claude_code", session = %found.reference, %request, "interrupting the running turn");
        self.write(&found, &stream::interrupt_line(&request))
            .await
            .map_err(|_| InterruptError::TransportUnavailable)
    }

    async fn message(
        &self,
        key: &str,
        session: &SessionId,
        mid: &str,
    ) -> Result<Option<Box<RawValue>>, ReadError> {
        let found = self.matching(key, session).ok_or(ReadError::SessionGone)?;
        let mut journal = found.journal.lock().await;
        journal
            .refresh()
            .map_err(|_| ReadError::TransportUnavailable)?;
        let mut bodies = journal
            .bodies(&[mid])
            .map_err(|_| ReadError::TransportUnavailable)?;
        bodies
            .remove(mid)
            .map(|body| {
                serde_json::value::to_raw_value(&body).map_err(|_| ReadError::TransportUnavailable)
            })
            .transpose()
    }

    async fn newest(
        &self,
        _key: &str,
        _session: &SessionId,
    ) -> Result<Vec<Box<RawValue>>, ReadError> {
        Err(ReadError::Unsupported)
    }

    /// A session with no process is idle: its next delivery starts one.
    async fn state(
        &self,
        key: &str,
        session: &SessionId,
    ) -> Result<(HostState, Option<Usage>), ReadError> {
        let found = self.matching(key, session).ok_or(ReadError::NotAdmitted)?;
        let state = found.state.lock().unwrap_or_else(|p| p.into_inner());
        Ok((
            if state.busy {
                HostState::Busy
            } else {
                HostState::Idle
            },
            None,
        ))
    }

    async fn stop(&self, key: &str, session: &SessionId) -> Result<(), crate::Error> {
        if let Some(found) = self.detach(key, session) {
            Self::stop_process(&found).await;
        }
        Ok(())
    }

    async fn delete(&self, key: &str, session: &SessionId) -> bool {
        let Some(found) = self.detach(key, session) else {
            return false;
        };
        Self::stop_process(&found).await;
        match std::fs::remove_dir_all(&found.folder) {
            Ok(()) => true,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => true,
            Err(error) => {
                tracing::warn!(target: "claude_code", session = %found.reference, %error, "the session's folder wasn't removed");
                false
            }
        }
    }
}

#[cfg(test)]
mod tests;
