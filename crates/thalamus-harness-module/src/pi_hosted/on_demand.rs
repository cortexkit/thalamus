//! The one-shot launches of send-started Pis. A slot counts until the holder is
//! proven gone, not just until the extension stops answering.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

use serde_json::{json, Value};
use tokio::sync::watch;

use super::{hosted_for, program_revision, record, Attached, Halt, HolderRecord, Settings};
use crate::pi_hosted::billing::Billing;
use crate::pi_hosted::rpc::PiRpc;
use crate::pi_hosted::sessions::SessionPaths;
use crate::runner::{host::Launch, Runner};

#[path = "on_demand/restart.rs"]
mod restart;
#[cfg(all(test, unix))]
#[path = "on_demand/tests.rs"]
mod tests;
#[path = "on_demand/workdir.rs"]
mod workdir;

/// How long the holder, Node, Pi, the extension and the sign-in plugins have to load and
/// report the session's tools. A fast computer needs less than a second, an old or busy one
/// most of a minute. A Pi that ends sooner ends the wait at once.
pub const SESSION_ATTACH_WITHIN: Duration = Duration::from_secs(60);

const SECRET_CLEANUP_WITHIN: Duration = Duration::from_secs(2);

use crate::runner::host::OpenSurface;

pub(crate) struct OpenMetadata {
    pub model: crate::pi_head::Model,
    pub outbox: bool,
    pub forks: bool,
    pub move_version: Option<String>,
}

pub struct SessionLaunch {
    pub key: String,
    pub paths: SessionPaths,
    pub launch: Launch,
    pub surface: OpenSurface,
}

#[derive(Clone)]
struct Opened {
    id: String,
    credential: String,
    generation: u64,
    names: Vec<String>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Reserved,
    Committing,
    Active,
    Retired,
}

#[derive(Clone)]
struct State {
    phase: Phase,
    opened: Option<Opened>,
    order: Option<Value>,
    failure: Option<String>,
    refusal: bool,
}

/// One process launch, named by the launch token's hash. Credential and readiness
/// evidence are local to this object, never looked up by the session key.
pub struct Generation {
    pub request: SessionLaunch,
    pub working_dir: PathBuf,
    pub agent_dir: PathBuf,
    hash: String,
    state: watch::Sender<State>,
    holder: OnceLock<HolderRecord>,
    program_revision: OnceLock<String>,
    rpc: OnceLock<Arc<PiRpc>>,
    broken_stdin: Arc<watch::Sender<Option<String>>>,
    pub(crate) open_metadata: OnceLock<OpenMetadata>,
    pub(crate) opening_credential: OnceLock<String>,
    pub(crate) reopen: Option<tokio::sync::Mutex<()>>,
    first_watch: std::sync::atomic::AtomicBool,
    pub(crate) empty_outbox_drained: std::sync::atomic::AtomicBool,
    stopped: watch::Sender<Option<bool>>,
    recorded: watch::Sender<Option<bool>>,
    cleaned: watch::Sender<bool>,
    #[cfg(all(test, target_os = "linux"))]
    pub(crate) ready_boot_seconds: OnceLock<f64>,
}

impl Generation {
    fn new(request: SessionLaunch, working_dir: PathBuf, agent_dir: PathBuf, hash: String) -> Self {
        Self {
            request,
            working_dir,
            agent_dir,
            hash,
            state: watch::Sender::new(State {
                phase: Phase::Reserved,
                opened: None,
                order: None,
                failure: None,
                refusal: false,
            }),
            holder: OnceLock::new(),
            program_revision: OnceLock::new(),
            rpc: OnceLock::new(),
            broken_stdin: Arc::new(watch::Sender::new(None)),
            open_metadata: OnceLock::new(),
            opening_credential: OnceLock::new(),
            reopen: None,
            first_watch: true.into(),
            empty_outbox_drained: false.into(),
            stopped: watch::Sender::new(None),
            recorded: watch::Sender::new(None),
            cleaned: watch::Sender::new(false),
            #[cfg(all(test, target_os = "linux"))]
            ready_boot_seconds: OnceLock::new(),
        }
    }

    /// Stable name for this launch, including while the runner parks its session.
    pub fn id(&self) -> &str {
        &self.hash
    }

    pub fn is_active(&self) -> bool {
        self.state.borrow().phase == Phase::Active
    }

    pub(crate) fn serves(&self, key: &str, session: &str) -> bool {
        let state = self.state.borrow();
        self.request.key == key
            && state.phase == Phase::Active
            && state
                .opened
                .as_ref()
                .is_some_and(|opened| opened.id == session)
    }

    pub fn rpc(&self) -> Option<Arc<PiRpc>> {
        self.rpc.get().cloned()
    }

    async fn wait_broken_stdin(&self) {
        let _ = self
            .broken_stdin
            .subscribe()
            .wait_for(Option::is_some)
            .await;
    }

    /// Whether a Pi that reports `cwd` and `file` runs in this launch's folder, on its file.
    fn runs_in(&self, cwd: &Path, file: &Path) -> bool {
        use crate::pi_hosted::place::same;
        same(&self.working_dir, cwd) && same(&self.request.paths.session_file, file)
    }

    pub(crate) fn check_open(&self, value: &Value) -> Result<(), &'static str> {
        if self.state.borrow().phase == Phase::Retired {
            return Err("pi_head_not_hosted");
        }
        let path = |name: &str| Path::new(value[name].as_str().unwrap_or_default());
        if !self.runs_in(path("cwd"), path("session_file")) {
            return Err("pi_session_mismatch");
        }
        if self.rpc.get().is_none() {
            return Err(crate::pi_head::RECOVERING);
        }
        Ok(())
    }

    pub(crate) fn native_id(&self) -> Option<String> {
        let state = self.state.borrow();
        (state.phase != Phase::Retired).then_some(())?;
        state
            .opened
            .as_ref()
            .map(|open| open.id.clone())
            .or_else(|| {
                self.reopen.as_ref()?;
                Some(self.request.launch.native_id.as_ref()?.0.clone())
            })
    }

    pub(crate) fn finish_reopen(&self) -> Result<bool, &'static str> {
        let mut result = Ok(false);
        self.state.send_if_modified(|state| match state.phase {
            Phase::Retired => {
                result = Err("pi_head_not_hosted");
                false
            }
            Phase::Active => false,
            _ => {
                state.phase = Phase::Active;
                result = Ok(true);
                true
            }
        });
        result
    }

    pub(crate) fn bound_id(&self) -> Option<String> {
        self.state
            .borrow()
            .opened
            .as_ref()
            .map(|open| open.id.clone())
    }

    pub(crate) fn take_first_watch(&self) -> bool {
        self.first_watch
            .swap(false, std::sync::atomic::Ordering::AcqRel)
    }

    /// On first open, identify this generation by its launch token, validate
    /// the reported working directory and journal path, and validate any
    /// durable native-id binding before calling this. Pass the credential and
    /// surface actually being answered; a retry before commit must pass the
    /// same values. This records no runner session. The first open answers
    /// `request.surface`; a relaunch may answer a surface read from the record.
    pub fn opened(
        &self,
        cwd: &Path,
        file: &Path,
        id: &str,
        credential: &str,
        surface: &OpenSurface,
        bind: impl FnOnce() -> Result<(), &'static str>,
    ) -> Result<(), &'static str> {
        if self.rpc.get().is_none() {
            return Err(crate::pi_head::RECOVERING);
        }
        if id.is_empty() || !self.runs_in(cwd, file) {
            return Err("pi_session_mismatch");
        }
        let names = surface
            .tools
            .iter()
            .map(|tool| {
                tool["name"]
                    .as_str()
                    .map(str::to_owned)
                    .ok_or("invalid_surface")
            })
            .collect::<Result<Vec<_>, _>>()?;
        let mut result = Ok(());
        let mut bind = Some(bind);
        self.state.send_if_modified(|state| {
            if state.phase == Phase::Retired {
                result = Err("pi_head_not_hosted");
                return false;
            }
            if let Some(opened) = &state.opened {
                let surface_changed = matches!(state.phase, Phase::Reserved | Phase::Committing)
                    && (opened.generation != surface.generation || opened.names != names);
                if opened.id != id || opened.credential != credential || surface_changed {
                    result = Err("pi_session_mismatch");
                }
                return false;
            }
            if let Err(error) = bind.take().expect("open checks at most once")() {
                result = Err(error);
                return false;
            }
            state.opened = Some(Opened {
                id: id.to_owned(),
                credential: credential.to_owned(),
                generation: surface.generation,
                names,
            });
            true
        });
        result
    }

    /// A watch routed by this holder's generation wakes only its own waiter.
    /// Pi may read back a different order; the installed names must be the same
    /// with no omissions or duplicates. Save Pi's order for the activation task.
    pub fn report_order(&self, credential: &str, report: &Value) -> bool {
        self.state.send_if_modified(|state| {
            let Some(opened) = &state.opened else {
                return false;
            };
            if state.phase != Phase::Reserved
                || state.order.is_some()
                || !crate::pi_head::open::secret_eq(&opened.credential, credential)
                || report["generation"].as_u64() != Some(opened.generation)
            {
                return false;
            }
            let Some(actual) = report["names"].as_array() else {
                return false;
            };
            let expected: BTreeSet<_> = opened.names.iter().map(String::as_str).collect();
            let actual_names: Option<BTreeSet<_>> = actual.iter().map(Value::as_str).collect();
            if actual.len() != expected.len() || actual_names.as_ref() != Some(&expected) {
                return false;
            }
            state.order = Some(report.clone());
            #[cfg(all(test, target_os = "linux"))]
            if let Some(seconds) = std::fs::read_to_string("/proc/uptime")
                .ok()
                .and_then(|text| text.split_whitespace().next()?.parse().ok())
            {
                let _ = self.ready_boot_seconds.set(seconds);
            }
            true
        })
    }

    /// A refusal is authority to stop only while the recorded holder is the
    /// process still there. The task checks again before requesting the stop.
    pub(crate) fn refuse(&self, reason: &str) {
        if reason != crate::pi_head::RECOVERING && self.holder.get().is_some_and(holder_live) {
            tracing::warn!(target: "pi_hosted", session = %self.request.launch.session_ref, %reason,
                "a Pi's attach was refused; the Pi is stopped");
            self.retire(reason, true);
        }
    }

    fn retire(&self, reason: &str, refusal: bool) -> bool {
        self.state.send_if_modified(|state| {
            if state.phase == Phase::Retired {
                return false;
            }
            state.phase = Phase::Retired;
            state.failure = Some(reason.to_owned());
            state.refusal = refusal;
            true
        })
    }

    pub(crate) async fn stop(&self) -> Result<bool, crate::Error> {
        if !self.retire("parked", false) {
            return Ok(false);
        }
        self.prove_stopped().await.map(|()| true)
    }

    pub(crate) async fn stop_owned(&self) -> Result<(), crate::Error> {
        self.retire("session_stopped", false);
        self.prove_stopped().await
    }

    pub(crate) async fn abandon(&self) -> Result<(), crate::Error> {
        self.recorded.send_if_modified(|state| {
            if state.is_some() {
                return false;
            }
            *state = Some(false);
            true
        });
        self.retire("launch_abandoned", false);
        self.prove_stopped().await?;
        self.cleaned.subscribe().wait_for(|done| *done).await?;
        Ok(())
    }

    async fn prove_stopped(&self) -> Result<(), crate::Error> {
        if self.wait_stopped().await {
            Ok(())
        } else {
            Err("the holder and its Pi are not proven gone".into())
        }
    }

    async fn wait_stopped(&self) -> bool {
        let mut done = self.stopped.subscribe();
        let gone = *done
            .wait_for(Option::is_some)
            .await
            .expect("generation owns the sender");
        gone == Some(true)
    }
}

fn holder_live(record: &HolderRecord) -> bool {
    let recorded = &record.holder.identity;
    thalamus_harness::process_identity::read_identity(recorded.pid)
        .is_ok_and(|current| current.as_ref() == Some(recorded))
}

pub struct Ready {
    pub native_id: String,
    pub tool_order: Value,
    pub rpc: Arc<PiRpc>,
}

pub enum Started {
    Existing(Arc<Generation>),
    Pending(PendingLaunch),
}

/// Owns an uncommitted generation. Dropping during spawn, tool installation,
/// model/thinking RPCs or the record write retires it; the holder task, not
/// this future, waits for and stops the process.
pub struct PendingLaunch {
    generation: Arc<Generation>,
    committed: bool,
}

impl PendingLaunch {
    pub fn generation(&self) -> &Arc<Generation> {
        &self.generation
    }

    /// Wait for this spawn's open and watch; the caller then sets the model
    /// and thinking level over this generation's RPC before returning Launched.
    pub async fn ready(&self) -> Result<Ready, Value> {
        let mut state = self.generation.state.subscribe();
        let state = state
            .wait_for(|state| state.phase == Phase::Retired || state.order.is_some())
            .await
            .expect("generation owns the sender")
            .clone();
        if state.phase == Phase::Retired {
            let reason = state
                .failure
                .clone()
                .unwrap_or_else(|| "startup_timeout".into());
            let _ = self.generation.abandon().await;
            return Err(error(&reason));
        }
        Ok(Ready {
            native_id: state
                .opened
                .as_ref()
                .expect("order requires open")
                .id
                .clone(),
            tool_order: state.order.clone().expect("ready order"),
            rpc: self.generation.rpc().expect("open requires the RPC pipe"),
        })
    }

    /// On an RPC refusal or an explicit abandon, retire this generation and
    /// wait for the stop. Keep the error code separate from the send reply's message.
    pub async fn fail(self, reason: &str, message: Option<String>) -> Value {
        self.generation.retire(reason, false);
        let _ = self.generation.abandon().await;
        match message {
            Some(message) => json!({"ok": false, "error": reason, "message": message}),
            None => error(reason),
        }
    }

    /// Transfer ownership immediately after the record commits, without an
    /// intervening await. The detached task flushes the staged order outside
    /// the sender's SessionGuard, then releases the reservation. The future
    /// supplied here must not enable record-dependent routes independently:
    /// they may enter, and intake may start, only after `is_active` is true.
    #[cfg(test)]
    pub fn commit(self, flush_order: impl Future<Output = ()> + Send + 'static) -> bool {
        self.commit_then(flush_order, || {})
    }

    pub(crate) fn commit_then(
        mut self,
        flush_order: impl Future<Output = ()> + Send + 'static,
        activated: impl FnOnce() + Send + 'static,
    ) -> bool {
        self.committed = true;
        self.generation.recorded.send_replace(Some(true));
        if !self.generation.state.send_if_modified(|state| {
            if state.phase != Phase::Reserved || state.order.is_none() {
                return false;
            }
            state.phase = Phase::Committing;
            true
        }) {
            return false;
        }
        let generation = self.generation.clone();
        tokio::spawn(async move {
            flush_order.await;
            if generation.state.send_if_modified(|state| {
                if state.phase != Phase::Committing {
                    return false;
                }
                state.phase = Phase::Active;
                true
            }) {
                activated();
            }
        });
        true
    }
}

impl Drop for PendingLaunch {
    fn drop(&mut self) {
        if !self.committed {
            self.generation.retire("launch_abandoned", false);
            self.generation.recorded.send_replace(Some(false));
        }
    }
}

fn error(code: &str) -> Value {
    match code {
        "pi_sessions_full" => {
            json!({"ok": false, "error": code, "message": "as many Pi chats are working as the settings allow at a time. Wait until one has finished, or raise \"Concurrent Pi sessions\" in Settings"})
        }
        "startup_timeout" => {
            json!({"ok": false, "error": code, "message": "the started Pi did not attach and report its tools in time"})
        }
        _ => json!({"ok": false, "error": code}),
    }
}

struct Slot {
    generation: Arc<Generation>,
    claimed: bool,
}

#[derive(Default)]
struct Room {
    slots: BTreeMap<String, Slot>,
    /// Startup proved these processes gone, but their exit is not recorded yet.
    /// Only the same session has to wait for that write.
    settling: BTreeSet<String>,
    /// Dead holders no longer occupy room. Until their credential cleanup
    /// finishes they still fence their key and take a vault slot.
    cleaning: BTreeMap<String, Arc<Generation>>,
    revision: u64,
}

enum Decision<'a> {
    SameKey(Arc<Generation>),
    CleanUp(Arc<Generation>),
    Park(Claim<'a>),
}

/// A room claim is for one exact generation. Cancellation of the admission
/// releases it, including cancellation while the runner is checking the victim.
struct Claim<'a> {
    room: &'a Mutex<Room>,
    generation: Arc<Generation>,
}

impl Drop for Claim<'_> {
    fn drop(&mut self) {
        let mut room = self.room.lock().unwrap();
        if let Some(slot) = room.slots.get_mut(&self.generation.request.key) {
            if Arc::ptr_eq(&slot.generation, &self.generation) {
                slot.claimed = false;
                room.revision += 1;
            }
        }
    }
}

pub struct Supervisor {
    settings: Arc<Settings>,
    runner: Weak<Runner>,
    startup: watch::Sender<bool>,
    halt: watch::Receiver<Halt>,
    room: Mutex<Room>,
    attach_within: Duration,
    billing: Billing,
}

impl Supervisor {
    pub(crate) fn sessions_max(&self) -> u32 {
        self.settings.sessions_max
    }

    pub(crate) fn data(&self) -> &Path {
        &self.settings.data
    }

    pub(crate) async fn move_version(
        &self,
    ) -> Result<String, crate::runner::program_refusal::NoProgram> {
        use crate::runner::program_refusal::NoProgram;
        use std::{process::Stdio, time::Duration};
        use tokio::io::AsyncReadExt;
        const STDOUT_LIMIT: u64 = 64 * 1024;
        let config = &hosted_for(&self.settings);
        let scratch = tempfile::tempdir_in(&self.settings.data).map_err(|why| {
            NoProgram::NoAnswer(format!("Pi version probe needs a private folder: {why}"))
        })?;
        #[cfg(unix)]
        let mut command = tokio::process::Command::new(&config.pi);
        #[cfg(windows)]
        let mut command = {
            let mut command = tokio::process::Command::new(config.node.join("node.exe"));
            command.arg(&config.pi);
            command
        };
        command
            .arg("--version")
            .kill_on_drop(true)
            .current_dir(scratch.path())
            .env_clear()
            .env("PATH", &config.node)
            .env("HOME", scratch.path())
            .env("PI_CODING_AGENT_DIR", scratch.path())
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        // Node on Windows ends at once without it: it finds the system's random numbers there.
        #[cfg(windows)]
        command.envs(std::env::var_os("SystemRoot").map(|root| ("SystemRoot", root)));
        let (status, bytes) = tokio::time::timeout(Duration::from_secs(10), async {
            let io_error = |why| NoProgram::NoAnswer(format!("pi --version: {why}"));
            let mut child = command.spawn().map_err(|why| {
                if why.kind() == std::io::ErrorKind::NotFound {
                    NoProgram::NotInstalled
                } else {
                    io_error(why)
                }
            })?;
            let mut stdout = child
                .stdout
                .take()
                .ok_or_else(|| NoProgram::Broken("pi --version has no stdout".into()))?
                .take(STDOUT_LIMIT + 1);
            let mut bytes = Vec::new();
            let read = async {
                stdout.read_to_end(&mut bytes).await.map_err(io_error)?;
                if bytes.len() as u64 > STDOUT_LIMIT {
                    return Err(NoProgram::Broken(
                        "pi --version exceeded 64 KiB of stdout".into(),
                    ));
                }
                Ok(())
            };
            let (status, ()) =
                tokio::try_join!(async { child.wait().await.map_err(io_error) }, read)?;
            Ok::<_, NoProgram>((status, bytes))
        })
        .await
        .map_err(|_| NoProgram::NoAnswer("pi --version did not answer".into()))??;
        let version = std::str::from_utf8(&bytes).unwrap_or_default().trim();
        if !status.success() || version.is_empty() || version.chars().any(char::is_whitespace) {
            return Err(NoProgram::Broken(
                "pi --version did not report a version".into(),
            ));
        }
        Ok(version.to_owned())
    }

    pub(crate) fn host(&self) -> &Arc<crate::pi_head::PiHeadHost> {
        &self.settings.host
    }

    pub(crate) fn endpoint(&self) -> Option<std::sync::Weak<crate::pi_head::open::Endpoint>> {
        self.settings.endpoint.clone()
    }

    pub(crate) fn runner(&self) -> Option<Arc<Runner>> {
        self.runner.upgrade()
    }

    pub(super) fn new(
        settings: Arc<Settings>,
        runner: Weak<Runner>,
        halt: watch::Receiver<Halt>,
    ) -> Self {
        Self {
            billing: Billing::new(&settings.data),
            settings,
            runner,
            startup: watch::Sender::new(false),
            halt,
            room: Mutex::default(),
            attach_within: SESSION_ATTACH_WITHIN,
        }
    }

    /// Open the admission gate only after all startup decisions and sweeps
    /// finish, including the decisions about holders carried across a restart.
    pub(super) fn startup_complete(&self) {
        self.startup.send_replace(true);
    }

    pub(crate) async fn await_startup(&self) -> Result<(), Value> {
        let mut startup = self.startup.subscribe();
        let mut halt = self.halt.clone();
        tokio::select! {
            _ = halt.wait_for(|halt| *halt != Halt::Run) => Err(error("module_stopping")),
            _ = startup.wait_for(|ready| *ready) => Ok(()),
        }
    }

    pub(crate) fn advance_return_billing_cut(
        &self,
        journal: &Path,
        key: &str,
        native: &str,
        bytes: u64,
    ) -> Result<(), String> {
        self.billing.advance_return_cut(journal, key, native, bytes)
    }

    /// Whether the session folder `stored`, which a chat's record names, is one of this
    /// module's, there or not.
    pub(crate) fn keeps(&self, stored: &Path) -> bool {
        crate::pi_hosted::sessions::launch_dir(self.data(), stored).is_some()
    }

    /// Declare the session folder of a chat whose journal was written back before a Pi ran on
    /// it here. A move that brought the chat to its earlier computer limits what counts.
    pub(crate) fn declare_returned(
        &self,
        launch: &crate::runner::host::Launch,
    ) -> Result<(), String> {
        let Some(paths) = &launch.private_host_paths else {
            return Ok(());
        };
        let runner = self.runner().ok_or("the runner isn't attached")?;
        let (_, imported_through_bytes) = runner
            .pi_move_billing_at(launch, paths)
            .map_err(|why| why.to_string())?;
        self.billing
            .declare_imported(paths, launch, imported_through_bytes)
            .map_err(|why| format!("the chat's session folder couldn't be declared: {why:?}"))?;
        match &launch.native_id {
            Some(native) => self.billing.bind(launch, &native.0, false),
            None => Ok(()),
        }
    }

    fn declare_session_root(
        &self,
        paths: &crate::runner::host::PrivateHostPaths,
        launch: &crate::runner::host::Launch,
    ) -> Result<(), crate::pi_hosted::billing::DeclareError> {
        if let Some(native) = &launch.native_id {
            workdir::reconcile_for_launch(
                &self.billing,
                &paths.session_dir.join("session.jsonl"),
                &launch.session_ref,
                &native.0,
                &launch.project_root,
            )
            .map_err(|why| crate::pi_hosted::billing::DeclareError::Unavailable(why.to_string()))?;
        }
        if let Some(runner) = self.runner() {
            let (pending, imported_through_bytes) =
                runner.pi_move_billing_at(launch, paths).map_err(|why| {
                    crate::pi_hosted::billing::DeclareError::Unavailable(why.to_string())
                })?;
            if pending
                || imported_through_bytes.is_some()
                || runner.pending_pi_import_at(launch, paths)
                || runner.pending_pi_harness_move_at(launch, paths)
            {
                return self
                    .billing
                    .declare_imported(paths, launch, imported_through_bytes);
            }
        }
        self.billing.declare(paths, launch)
    }

    /// Request a one-shot launch. The caller passes the current settings reader
    /// so a limit change while this request waits for startup, a same-key
    /// launch, or a victim's stop applies to its next room decision.
    pub async fn start(
        self: &Arc<Self>,
        mut request: SessionLaunch,
        sessions_max: impl Fn() -> u32 + Send,
    ) -> Result<Started, Value> {
        self.await_startup().await?;
        let Some(session_dir) = request.paths.session_file.parent() else {
            return Err(error("pi_session_path_taken"));
        };
        let paths = crate::runner::host::PrivateHostPaths {
            holder_id: request.paths.host_id.clone(),
            session_dir: session_dir.to_path_buf(),
        };
        if !paths.holder_id.starts_with("pi-session.")
            || request
                .launch
                .private_host_paths
                .as_ref()
                .is_some_and(|stored| stored != &paths)
        {
            return Err(error("pi_session_path_taken"));
        }
        request.launch.private_host_paths = Some(paths);
        let no_folder = || {
            json!({"ok": false, "error": "invalid_working_directory",
                "folder": request.launch.project_root})
        };
        // Only a missing or non-directory path ends recovery. Other I/O failures
        // do not establish that the working directory is gone.
        let working_dir_error = |err: std::io::Error| match err.kind() {
            std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory => no_folder(),
            _ => error("pi_start_failed"),
        };
        let working_dir =
            std::fs::canonicalize(&request.launch.project_root).map_err(working_dir_error)?;
        if !std::fs::metadata(&working_dir)
            .map_err(working_dir_error)?
            .is_dir()
        {
            return Err(no_folder());
        }
        // The time a Pi has to attach starts later: a first start copies the person's Pi and
        // fetches its sign-ins.
        if let Some(pi) = &self.settings.persons {
            use crate::harness_programs::NotStarted;
            pi.launch(&self.settings.hosted)
                .await
                .map_err(|why| match why {
                    NotStarted::Missing(missing) => missing.launch_reply(crate::pi_head::HARNESS),
                    NotStarted::Unanswered(why) => {
                        json!({"ok": false, "error": "host_unavailable", "message": why.reason})
                    }
                })?;
        }
        let agent_dir = crate::pi_hosted::sessions::prepare_agent(
            &self.settings.data,
            self.settings.health.as_deref(),
        )?;
        let token = super::launch_token();
        let generation = Arc::new(Generation::new(
            request,
            working_dir,
            agent_dir,
            crate::pi_head::launch_hash(&token),
        ));
        let key = &generation.request.key;
        if self.unclaimed_holder(&generation) {
            return Err(error("resume_unsupported"));
        }
        let mut excluded = BTreeSet::new();
        loop {
            if *self.halt.borrow() != Halt::Run {
                return Err(error("module_stopping"));
            }
            let max = sessions_max() as usize;
            let (revision, candidates) = {
                let room = self.room.lock().unwrap();
                let candidates = if !room.slots.contains_key(key) && room.slots.len() >= max {
                    room.slots
                        .values()
                        .filter(|slot| !slot.claimed && !excluded.contains(slot.generation.id()))
                        .map(|slot| slot.generation.clone())
                        .collect::<Vec<_>>()
                } else {
                    Vec::new()
                };
                (room.revision, candidates)
            };
            // Store reads and the session guard must never be under the room lock.
            let runner = self.runner.upgrade();
            let mut idle = candidates
                .into_iter()
                .filter_map(|candidate| {
                    if !candidate.is_active() {
                        return None;
                    }
                    let victim = &candidate.request;
                    let since = runner.as_ref()?.room_idle_since(
                        &victim.launch.session_ref,
                        &victim.key,
                        candidate.id(),
                    )?;
                    Some((since, candidate))
                })
                .collect::<Vec<_>>();
            idle.sort_by(|(a_time, a), (b_time, b)| (a_time, a.id()).cmp(&(b_time, b.id())));
            let victim = {
                let mut room = self.room.lock().unwrap();
                if *self.halt.borrow() != Halt::Run {
                    return Err(error("module_stopping"));
                }
                if room.revision != revision {
                    continue;
                }
                if room.settling.contains(key) {
                    return Err(error("host_unavailable"));
                }
                if let Some(slot) = room.slots.get(key) {
                    Decision::SameKey(slot.generation.clone())
                } else if let Some(cleaning) = room.cleaning.get(key) {
                    Decision::CleanUp(cleaning.clone())
                } else if room.slots.len() < max {
                    if room.slots.len() + room.cleaning.len() < max {
                        room.slots.insert(
                            key.clone(),
                            Slot {
                                generation: generation.clone(),
                                claimed: false,
                            },
                        );
                        room.revision += 1;
                        break;
                    }
                    Decision::CleanUp(
                        room.cleaning
                            .values()
                            .next()
                            .expect("cleanup keeps its vault slot")
                            .clone(),
                    )
                } else {
                    let Some((_, victim)) = idle
                        .into_iter()
                        .find(|(_, candidate)| candidate.is_active())
                    else {
                        return Err(error("pi_sessions_full"));
                    };
                    room.slots
                        .get_mut(&victim.request.key)
                        .expect("unchanged room")
                        .claimed = true;
                    room.revision += 1;
                    Decision::Park(Claim {
                        room: &self.room,
                        generation: victim,
                    })
                }
            };
            match victim {
                Decision::SameKey(other) => {
                    if other.reopen.is_some() && !other.is_active() {
                        return Err(error("resume_unsupported"));
                    }
                    let mut state = other.state.subscribe();
                    let mut halt = self.halt.clone();
                    let active = tokio::select! {
                        _ = halt.wait_for(|halt| *halt != Halt::Run) => return Err(error("module_stopping")),
                        result = state.wait_for(|state| matches!(state.phase, Phase::Active | Phase::Retired)) =>
                            result.expect("generation owns the sender").phase == Phase::Active,
                    };
                    if active {
                        return Ok(Started::Existing(other));
                    }
                    if !other.wait_stopped().await {
                        return Err(error("pi_sessions_full"));
                    }
                }
                Decision::CleanUp(old) => {
                    let mut clean = old.cleaned.subscribe();
                    let mut halt = self.halt.clone();
                    tokio::select! {
                        _ = halt.wait_for(|halt| *halt != Halt::Run) => return Err(error("module_stopping")),
                        _ = clean.wait_for(|done| *done) => {},
                    }
                }
                Decision::Park(claim) => {
                    let victim = &claim.generation;
                    let request = &victim.request;
                    let parked = runner
                        .as_ref()
                        .expect("idle candidate needs a runner")
                        .park_host_generation(
                            &request.launch.session_ref,
                            &request.key,
                            victim.id(),
                        )
                        .await;
                    if !matches!(parked, Ok(true)) {
                        excluded.insert(victim.id().to_owned());
                    }
                }
            }
        }
        let launch = &generation.request.launch;
        let paths = launch.private_host_paths.as_ref().expect("selected paths");
        let declaration = self.declare_session_root(paths, launch);
        if let Err(error) = declaration {
            self.forget(&generation, false);
            generation.retire("pi_billing_unavailable", false);
            generation.stopped.send_replace(Some(true));
            generation.cleaned.send_replace(true);
            return Err(error.reply());
        }
        self.settings.host.register_session_generation(&generation);
        let supervisor = self.clone();
        let owned = generation.clone();
        tokio::spawn(async move { supervisor.run(owned, token).await });
        Ok(Started::Pending(PendingLaunch {
            generation,
            committed: false,
        }))
    }

    pub(super) async fn settled(&self) {
        let outstanding: Vec<_> = {
            let room = self.room.lock().unwrap();
            room.slots
                .values()
                .map(|slot| &slot.generation)
                .chain(room.cleaning.values())
                .cloned()
                .collect()
        };
        for generation in outstanding {
            if generation.wait_stopped().await {
                let _ = generation.cleaned.subscribe().wait_for(|done| *done).await;
            }
        }
    }

    pub(super) async fn maintain(self: Arc<Self>) {
        if self.await_startup().await.is_err() {
            return;
        }
        let mut halt = self.halt.clone();
        loop {
            self.maintain_billing();
            tokio::select! {
                _ = halt.wait_for(|halt| *halt != Halt::Run) => break,
                _ = self.replace_outdated() => {},
            }
            let minutes = self.settings.idle_stop_minutes;
            tokio::select! {
                _ = halt.wait_for(|halt| *halt != Halt::Run) => break,
                _ = self.park_idle(Duration::from_secs(u64::from(minutes) * 60)) => {},
            }
            tokio::select! {
                _ = halt.wait_for(|halt| *halt != Halt::Run) => break,
                _ = tokio::time::sleep(self.settings.poll) => {},
            }
        }
    }

    /// Let the reader of every finished session's journal be done with it: Astrocyte
    /// acknowledges reading it, and the grace time is over. Answers how many there are.
    #[cfg(all(test, unix))]
    pub(crate) fn readers_done_for_test(&self) -> usize {
        self.billing
            .backdate_done(crate::billing_roots::DELETE_AFTER_MS);
        let roots: Value =
            serde_json::from_slice(&std::fs::read(self.data().join("pi/roots.json")).unwrap())
                .unwrap();
        let read: Vec<Value> = roots["roots"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|root| root["state"] == "done")
            .map(|root| json!({"session": root["owner_session"], "at_ms": root["done_at_ms"]}))
            .collect();
        let acks = self.data().parent().unwrap().join("astrocyte/acks");
        std::fs::create_dir_all(&acks).unwrap();
        std::fs::write(
            acks.join("pi.json"),
            json!({"version": 1, "read_through": read}).to_string(),
        )
        .unwrap();
        read.len()
    }

    fn maintain_billing(&self) {
        let runner = self.runner();
        let now = runner
            .as_ref()
            .map_or_else(|| crate::now().0, |runner| runner.now());
        let tracker_absent = runner
            .as_ref()
            .is_some_and(|runner| runner.tracker_absent());
        // A released session's journal is read until the runner erases the session, which
        // it does within a minute or so of the reader letting go. Read before the billing
        // lock is taken, so that no store read runs under it.
        let served = self
            .billing
            .done()
            .into_iter()
            .filter(|(folder, reference)| {
                runner.as_ref().is_some_and(|runner| {
                    runner.session(reference).is_ok_and(|session| {
                        session.is_some_and(|session| {
                            session.expired_at.is_none()
                                && session
                                    .launch
                                    .private_host_paths
                                    .as_ref()
                                    .is_some_and(|paths| &paths.session_dir == folder)
                        })
                    })
                })
            })
            .map(|(folder, _)| folder)
            .collect();
        self.billing.maintain(
            self.settings.health.as_deref(),
            now,
            tracker_absent,
            &served,
        );
    }

    pub(crate) fn bind_billing(
        &self,
        generation: &Generation,
        session: &str,
        rebind: bool,
    ) -> Result<(), String> {
        self.billing
            .bind(&generation.request.launch, session, rebind)
    }

    pub(crate) fn mark_prompt(
        &self,
        generation: &Generation,
        session: &str,
    ) -> Result<bool, String> {
        self.billing
            .mark_prompt(&generation.request.launch, session)
    }

    pub(crate) fn undo_prompt_mark(
        &self,
        generation: &Generation,
        session: &str,
    ) -> Result<(), String> {
        self.billing
            .undo_prompt_mark(&generation.request.launch, session)
    }

    /// Stop the Pi of the session `launch` for good, through its holder: whether no Pi can
    /// write its journal any more.
    async fn stop_for_good(&self, key: &str, launch: &Launch) -> bool {
        let Some(paths) = &launch.private_host_paths else {
            return true;
        };
        let generation = self
            .room
            .lock()
            .unwrap()
            .slots
            .get(key)
            .map(|slot| slot.generation.clone());
        if let Some(generation) = generation {
            if generation.request.launch.private_host_paths.as_ref() != Some(paths)
                || generation.stop_owned().await.is_err()
            {
                return false;
            }
        }
        self.holder_gone(&paths.holder_id)
    }

    /// Stop the Pi of a session that is to be erased, tell Astrocyte that its journal is
    /// complete, and answer whether Astrocyte no longer needs it. Until it doesn't, the
    /// journal stays and the runner goes on serving the session's reads from it.
    pub(crate) async fn retirement_reader_ready(
        &self,
        key: &str,
        launch: &Launch,
        now: u64,
        tracker_absent: bool,
    ) -> Result<bool, String> {
        if !self.stop_for_good(key, launch).await {
            return Err("the holder and its Pi are not proven gone".into());
        }
        self.billing.finish(launch, now)?;
        self.billing.reader_ready(launch, now, tracker_absent)
    }

    pub(crate) async fn delete_recorded(&self, key: &str, launch: &Launch) -> bool {
        if !self.stop_for_good(key, launch).await {
            return false;
        }
        let Some(paths) = &launch.private_host_paths else {
            return true;
        };
        let Some(launch_dir) =
            crate::pi_hosted::sessions::launch_dir(self.data(), &paths.session_dir)
        else {
            return false;
        };
        self.finish_billing(launch, &launch_dir)
    }

    /// Wait until no Pi runs on the journal at `paths` that the runner has no session for. A
    /// start that failed leaves its Pi to be stopped in the background.
    pub(crate) async fn settle_unstarted(&self, paths: &SessionPaths) -> Result<(), String> {
        let running = {
            let room = self.room.lock().unwrap();
            let slots = room.slots.values().map(|slot| &slot.generation);
            slots
                .chain(room.cleaning.values())
                .find(|generation| generation.request.paths.session_file == paths.session_file)
                .cloned()
        };
        if let Some(generation) = running {
            generation
                .abandon()
                .await
                .map_err(|error| error.to_string())?;
        }
        if self.holder_gone(&paths.host_id) {
            Ok(())
        } else {
            Err("a Pi may still run on the new session's journal".into())
        }
    }

    pub(crate) fn forget_unstarted(&self, paths: &SessionPaths) -> Result<(), String> {
        if let Err(error) = crate::pi_hosted::sessions::remove_launch_folder(&paths.launch_dir) {
            tracing::warn!(target: "pi_hosted", %error, "Pi launch logs could not be removed");
        }
        let folder = paths.session_file.parent().expect("planned journal");
        self.billing.forget_unstarted(folder)
    }

    fn holder_gone(&self, id: &str) -> bool {
        if !crate::pi_hosted::sessions::is_session_holder(id) {
            return false;
        }
        let path = record::record_path(&thalamus_holder::holders_dir(self.data()), id);
        record::read_record(&path).is_ok_and(|found| {
            found.is_none_or(|found| {
                found.host_id == id && record::absence(&found) == record::Absence::Gone
            })
        })
    }

    /// Delete the holder record of an ended Pi whose chat has moved to another harness. The
    /// moved chat's rows here stay frozen, so the Pi's end is never written into them. Version
    /// 0.1.4 tries that at every start for each record it finds, and lets no Pi chat start
    /// until it succeeds. A person who goes back from this version to that one needs the
    /// record gone.
    fn forget_left(&self, runner: &Runner, reference: &str, id: &str) {
        if !runner.has_left(reference) || !self.holder_gone(id) {
            return;
        }
        let path = record::record_path(&thalamus_holder::holders_dir(self.data()), id);
        match std::fs::remove_file(path) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                tracing::warn!(target: "pi_hosted", holder = %id, %error,
                    "the record of a moved chat's ended Pi could not be deleted");
            }
            _ => {}
        }
    }

    /// Replace the Pis whose model catalog data is no longer trusted, and those that found no
    /// connection since the computer's proxy settings changed. Each takes no new
    /// turn from here on, finishes the one it runs, and is stopped. Its session's next
    /// turn, one that waits already included, starts a new Pi once one may be launched.
    ///
    /// A Pi for which only the proxy settings changed goes on taking turns, and is stopped at a
    /// moment when it runs none.
    async fn replace_outdated(&self) {
        use crate::{
            proxy_change::{Change, REASON},
            runner::held_ends::HeldHost,
        };
        let Some(runner) = self.runner() else { return };
        let generations: Vec<_> = self
            .room
            .lock()
            .unwrap()
            .slots
            .values()
            .filter(|slot| !slot.claimed && slot.generation.is_active())
            .map(|slot| slot.generation.clone())
            .collect();
        for generation in generations {
            let Some(found) = generation.holder.get() else {
                continue;
            };
            let host = &found.host_id;
            let proxy = super::proxy_change(&self.settings, found, &generation.agent_dir);
            let quiet = || {
                generation
                    .rpc()
                    .is_none_or(|rpc| self.host().quiet_for_update(&rpc))
            };
            let Some(deadline) = runner.host_drain_deadline(host) else {
                let head = HeldHost::PiHead(generation.request.paths.session_file.clone());
                let max = self.settings.update.max();
                let failed = || (proxy == Some(Change::Now)).then(|| REASON.into());
                if let Some(why) = self.settings.compat.untrusted(found).or_else(failed) {
                    runner.begin_host_drain(host, head, why, max);
                } else if proxy.is_some()
                    && quiet()
                    && runner.begin_host_drain_if_idle(host, head, REASON.into(), max)
                {
                    self.replace_generation(&runner, &generation, false).await;
                }
                continue;
            };
            let idle = runner.host_drain_idle(host).unwrap_or(false) && quiet();
            let bound = !idle && tokio::time::Instant::now() >= deadline;
            if idle || bound {
                self.replace_generation(&runner, &generation, bound).await;
            }
        }
    }

    async fn replace_generation(
        &self,
        runner: &crate::runner::Runner,
        generation: &Arc<Generation>,
        bound: bool,
    ) {
        let request = &generation.request;
        let host = &request.paths.host_id;
        runner.stopping_for_host_update(host, bound);
        if bound {
            let _ = tokio::time::timeout(
                crate::runner::CALLS_SETTLE_WITHIN + super::STOP_BOUND,
                runner.interrupt_host_drain(host),
            )
            .await;
        }
        let parked = runner
            .park_host_generation(&request.launch.session_ref, &request.key, generation.id())
            .await
            .unwrap_or(false);
        // A session with a send still waiting can't be parked. The Pi is stopped under it,
        // and the runner starts another as after any Pi that ended.
        if !parked {
            generation.retire(crate::runner::held_ends::PLUGIN_REPLACED, false);
        }
        if generation.wait_stopped().await {
            let _ = generation.cleaned.subscribe().wait_for(|done| *done).await;
        }
        runner.finish_host_drain(host);
    }

    pub(in crate::pi_hosted) async fn park_idle(&self, idle: Duration) {
        let Some(runner) = self.runner() else { return };
        let candidates: Vec<_> = self
            .room
            .lock()
            .unwrap()
            .slots
            .values()
            .filter(|slot| !slot.claimed && slot.generation.is_active())
            .map(|slot| slot.generation.clone())
            .collect();
        if candidates.is_empty() {
            return;
        }
        // Both inputs are shared by every launch. Measure once per pass, not
        // once per session, and keep the listed heads' drain independent.
        let settings = self.settings.clone();
        let revision = tokio::task::spawn_blocking(move || {
            program_revision(&hosted_for(&settings), &settings.home)
        })
        .await
        .ok()
        .and_then(Result::ok);
        let due = runner.now().saturating_sub(idle.as_millis() as u64);
        for candidate in candidates {
            let request = &candidate.request;
            let reference = &request.launch.session_ref;
            let id = candidate.id();
            let Some(since) = runner.room_idle_since(reference, &request.key, id) else {
                continue;
            };
            let outdated = revision
                .as_ref()
                .zip(candidate.program_revision.get())
                .is_some_and(|(now, then)| now != then);
            if outdated || since <= due {
                let cutoff = (!outdated).then_some(due);
                if let Err(error) = runner
                    .park_idle_host_generation(reference, &request.key, id, cutoff)
                    .await
                {
                    tracing::warn!(target: "pi_hosted", key = %request.key, %error, "idle Pi could not be parked");
                }
            }
        }
    }

    fn generations(&self) -> Vec<Arc<Generation>> {
        let room = self.room.lock().unwrap();
        let slots = room.slots.values();
        slots.map(|slot| slot.generation.clone()).collect()
    }

    /// Whether the end of these Pis would cut something off: a chat works in one, or one is
    /// being started for a chat.
    pub(crate) fn in_use(&self) -> bool {
        let runner = self.runner();
        self.generations().iter().any(|generation| {
            let phase = generation.state.borrow().phase;
            match phase {
                Phase::Retired => false,
                // One of an earlier module instance that hasn't come back yet isn't at work as
                // far as anybody knows.
                Phase::Reserved | Phase::Committing => generation.reopen.is_none(),
                Phase::Active => runner.as_ref().is_some_and(|runner| {
                    let request = &generation.request;
                    runner.generation_has_work(
                        &request.launch.session_ref,
                        &request.key,
                        generation.id(),
                    )
                }),
            }
        })
    }

    /// Stop every Pi whose chat has nothing to do, however short it has been idle, because the
    /// program is about to be removed. The chat's next message starts another.
    pub(crate) async fn stop_idle(&self) {
        let Some(runner) = self.runner() else { return };
        let stops = self
            .generations()
            .into_iter()
            .filter(|generation| generation.is_active())
            .map(|generation| {
                let runner = &runner;
                async move {
                    let request = &generation.request;
                    let stopped = runner
                        .end_generation_for_removal(
                            &request.launch.session_ref,
                            &request.key,
                            generation.id(),
                        )
                        .await;
                    if let Err(error) = stopped {
                        tracing::warn!(target: "pi_hosted", key = %request.key, %error, "an idle Pi could not be stopped for a removal");
                    }
                }
            });
        futures_util::future::join_all(stops).await;
    }

    fn forget(&self, generation: &Arc<Generation>, clean_secret: bool) {
        self.settings.host.forget_on_demand_binding(generation);
        self.settings
            .host
            .forget_session_generation(generation.id());
        let mut room = self.room.lock().unwrap();
        if room
            .slots
            .get(&generation.request.key)
            .is_some_and(|slot| slot.generation.id() == generation.id())
        {
            room.slots.remove(&generation.request.key);
            if clean_secret {
                room.cleaning
                    .insert(generation.request.key.clone(), generation.clone());
            }
            room.revision += 1;
        }
    }

    async fn clean_secret(&self, generation: &Generation) {
        let id = &generation.request.paths.host_id;
        if !matches!(
            tokio::time::timeout(
                SECRET_CLEANUP_WITHIN,
                self.settings.secrets.delete_holder(id)
            )
            .await,
            Ok(Ok(()))
        ) {
            tracing::warn!(target: "pi_hosted", key = %generation.request.key, "a stopped Pi's vault secret could not be removed; leaving it for startup cleanup");
        }
        let mut room = self.room.lock().unwrap();
        room.cleaning.remove(&generation.request.key);
        room.revision += 1;
        generation.cleaned.send_replace(true);
    }

    async fn run(&self, generation: Arc<Generation>, token: String) {
        let mut halt = self.halt.clone();
        let mut state = generation.state.subscribe();
        let deadline = tokio::time::Instant::now() + self.attach_within;
        // Don't cancel the spawn future: the holder may already have been
        // started even though its record hasn't been returned to us yet.
        let launched = if state.borrow().phase != Phase::Retired {
            self.spawn(&generation, &token).await
        } else {
            Err("launch abandoned before starting its holder".to_owned())
        };
        let attached = match launched {
            Ok(attached) => Some(attached),
            Err(why) => {
                tracing::warn!(target: "pi_hosted", key = %generation.request.key, %why,
                    "the on-demand Pi could not start");
                let code = if tokio::time::Instant::now() >= deadline {
                    "startup_timeout"
                } else {
                    "pi_start_failed"
                };
                generation.retire(code, false);
                None
            }
        };
        if let Some(attached) = &attached {
            tokio::select! {
                _ = halt.wait_for(|halt| *halt != Halt::Run) => {},
                _ = generation.wait_broken_stdin() => { generation.retire("stdin_broken", false); },
                _ = attached.wait_end() => { generation.retire("pi_holder_ended", false); },
                waited = tokio::time::timeout_at(deadline, state.wait_for(|s| s.order.is_some() || s.phase == Phase::Retired)) => {
                    if waited.is_err() { generation.retire("startup_timeout", false); }
                },
            };
        }
        self.track(generation, attached).await;
    }

    async fn track(&self, generation: Arc<Generation>, attached: Option<Arc<Attached>>) {
        let mut halt = self.halt.clone();
        let mut state = generation.state.subscribe();
        if let Some(attached) = &attached {
            tokio::select! {
                biased;
                _ = state.wait_for(|s| s.phase == Phase::Retired) => {},
                _ = generation.wait_broken_stdin() => { generation.retire("stdin_broken", false); },
                _ = attached.wait_end() => { generation.retire("pi_holder_ended", false); },
                _ = halt.wait_for(|halt| *halt != Halt::Run) => {},
            }
        }
        if *halt.borrow() == Halt::Release
            && (generation.is_active()
                || (generation.reopen.is_some() && state.borrow().phase != Phase::Retired))
        {
            self.settings.host.leave_to_next(generation.id());
            generation.retire("module_stopping", false);
            self.forget(&generation, false);
            generation.stopped.send_replace(Some(true));
            generation.cleaned.send_replace(true);
            return;
        }
        generation.retire("module_stopping", false);
        let (reason, refusal) = {
            let state = state.borrow();
            (
                state
                    .failure
                    .clone()
                    .expect("retired generation has a reason"),
                state.refusal,
            )
        };
        let found = generation.holder.get();
        let attached = match (attached, found) {
            (None, Some(found)) => self.reattach_to_stop(found).await,
            (attached, _) => attached,
        };
        if let Some(attached) = &attached {
            if attached.ended().is_none() && (!refusal || holder_live(&attached.record)) {
                tracing::info!(target: "pi_hosted", session = %generation.request.launch.session_ref,
                    %reason, "stopping a session's Pi");
                if let Err(why) = attached.stop(&reason).await {
                    tracing::warn!(target: "pi_hosted", key = %generation.request.key, %why,
                        "the on-demand Pi holder did not take the stop");
                }
            }
        }
        let gone = match found {
            None => self.holder_gone(&generation.request.paths.host_id),
            Some(found) => self.wait_gone(found, super::STOP_BOUND).await,
        };
        if gone {
            self.finish_gone(&generation, attached.as_deref(), found, &reason)
                .await;
        } else {
            generation.stopped.send_replace(Some(false));
            // A failed stop keeps counting until the holder is proven gone.
            let Some(found) = found else {
                // The failed spawn may have left a holder we cannot identify. Keep the
                // path and slot reserved until the next startup can classify its record.
                return;
            };
            loop {
                if *halt.borrow() != Halt::Run {
                    break;
                }
                if self.wait_gone(found, Duration::from_secs(1)).await {
                    self.finish_gone(&generation, attached.as_deref(), Some(found), &reason)
                        .await;
                    break;
                }
            }
        }
    }

    async fn finish_gone(
        &self,
        generation: &Arc<Generation>,
        attached: Option<&Attached>,
        found: Option<&HolderRecord>,
        stop: &str,
    ) {
        self.settings
            .secrets
            .revoke_relay(&generation.request.paths.host_id);
        let running = *self.halt.borrow() == Halt::Run;
        let reference = &generation.request.launch.session_ref;
        let key = &generation.request.key;
        let unexpected = !matches!(stop, "parked" | "session_stopped" | "module_stopping");
        let mut unlanded = BTreeSet::new();
        if running && unexpected && *generation.recorded.borrow() == Some(true) {
            if let Some(endpoint) = self.endpoint().and_then(|endpoint| endpoint.upgrade()) {
                // No more journal writes are possible. Use the normal landing check
                // before we discard this generation's in-memory handoffs.
                if endpoint.take_in(reference, false).await.is_ok() {
                    unlanded = self.host().unlanded_generation(key, generation.id());
                }
            }
        }
        let recorded = *generation.recorded.borrow();
        let reason = if stop == "stdin_broken" {
            crate::runner::held_ends::HOST_STDIN_BROKEN
        } else {
            exit_reason(attached)
        };
        if running && unexpected && recorded == Some(true) {
            // Finish the runner transition before removing the binding. Until then,
            // an observer must still see a holder-managed session, not a missing host.
            self.settle_exit(generation, reason, &unlanded).await;
        }
        let disposition = if let Some(recorded) = recorded {
            recorded
        } else {
            // The caller may wait for the stop before dropping the launch lease. Keep
            // the key unavailable until we know whether the runner wrote its record.
            generation.stopped.send_replace(Some(true));
            *generation
                .recorded
                .subscribe()
                .wait_for(Option::is_some)
                .await
                .expect("generation owns its sender")
                .as_ref()
                .expect("disposition ready")
        };
        if !disposition && generation.request.launch.native_id.is_none() {
            let _ = self.finish_billing(
                &generation.request.launch,
                &generation.request.paths.launch_dir,
            );
        }
        self.forget(generation, found.is_some());
        generation.stopped.send_replace(Some(true));
        if found.is_some() {
            self.clean_secret(generation).await;
        } else {
            generation.cleaned.send_replace(true);
        }
        if let Some(pi) = self.settings.persons.clone() {
            tokio::spawn(async move { pi.clean_up().await });
        }
        if !running || stop == "session_stopped" || (unexpected && recorded == Some(true)) {
            return;
        }
        if disposition {
            self.settle_exit(generation, reason, &unlanded).await;
        }
    }

    fn finish_billing(&self, launch: &Launch, launch_dir: &Path) -> bool {
        if let Err(error) = crate::pi_hosted::sessions::remove_launch_folder(launch_dir) {
            tracing::warn!(target: "pi_hosted", %error, "Pi launch logs could not be removed");
        }
        let now = self
            .runner()
            .map_or_else(|| crate::now().0, |runner| runner.now());
        let finished = self.billing.finish(launch, now);
        self.maintain_billing();
        // The pass above deletes the folder at once when no reader needs it any more.
        let result = match finished {
            Ok(false) => self.billing.finish(launch, now),
            finished => finished,
        };
        match result {
            Ok(removed) => removed,
            Err(error) => {
                tracing::warn!(target: "pi_hosted", session = %launch.session_ref, %error, "Pi's billing declaration could not be finalized");
                false
            }
        }
    }

    async fn settle_exit(
        &self,
        generation: &Generation,
        reason: &str,
        unlanded: &BTreeSet<String>,
    ) {
        let reference = &generation.request.launch.session_ref;
        let key = &generation.request.key;
        while let Some(runner) = self.runner() {
            match runner
                .park_exited_generation(reference, key, generation.id(), reason, unlanded)
                .await
            {
                Ok(()) => {
                    self.forget_left(&runner, reference, &generation.request.paths.host_id);
                    break;
                }
                Err(error) => {
                    tracing::warn!(target: "pi_hosted", %key, %error, "could not settle the ended Pi generation; retrying")
                }
            }
            if *self.halt.borrow() != Halt::Run {
                break;
            }
            tokio::time::sleep(self.settings.reask).await;
        }
    }

    async fn wait_gone(&self, found: &HolderRecord, within: Duration) -> bool {
        let path = record::record_path(
            &thalamus_holder::holders_dir(&self.settings.data),
            &found.host_id,
        );
        let deadline = tokio::time::Instant::now() + within;
        loop {
            // The first record can predate the keeper and Pi. A current record
            // from the same holder is required before freeing the key.
            if record::read_record(&path).is_ok_and(|current| {
                current.is_some_and(|current| {
                    current.holder.identity == found.holder.identity
                        && record::absence(&current) == record::Absence::Gone
                })
            }) {
                return true;
            }
            if tokio::time::Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

fn exit_reason(attached: Option<&Attached>) -> &'static str {
    use crate::runner::held_ends;
    match attached.and_then(Attached::ended) {
        Some(super::End::Exit(exit)) => crate::held_exit::reason_of(Some(exit.reason)),
        Some(super::End::Lost(_)) => held_ends::HOLDER_LOST,
        None => crate::held_exit::reason_of(None),
    }
}

impl Supervisor {
    async fn spawn(&self, generation: &Generation, token: &str) -> Result<Arc<Attached>, String> {
        let settings = &self.settings;
        let request = &generation.request;
        crate::pi_hosted::billing::private_dir(
            request.paths.launch_dir.parent().expect("launch tree"),
        )
        .map_err(|error| error.to_string())?;
        let (hosted, catalog, hold) = super::launch_config(settings).await?;
        let _ = generation
            .program_revision
            .set(program_revision(&hosted, &settings.home)?);
        let input =
            super::session_launch_for(&request.paths.session_file, settings, &hosted, token)?;
        let held = thalamus_harness_pi::host::prepare_held_session(
            input,
            generation.working_dir.clone(),
            generation.agent_dir.clone(),
            request.paths.launch_dir.clone(),
        )
        .await
        .map_err(|error| error.to_string())?;
        let record = super::HeadRecord {
            name: request.key.clone(),
            session_file: held.session_file.clone(),
            agent_dir: generation.agent_dir.clone(),
        };
        let digests = super::head_digests(
            &record,
            &hosted,
            &settings.home,
            settings.vault_relay.is_some(),
            &settings.data,
            settings.commit.as_deref(),
        )?;
        let mut env: std::collections::BTreeMap<_, _> = held.env.into_iter().collect();
        catalog.apply_trust(&mut env);
        let spec = thalamus_holder::LaunchSpec {
            host_id: request.paths.host_id.clone(),
            kind: "pi".into(),
            program: held.executable,
            args: held.arguments,
            env,
            env_clear: true,
            cwd: Some(held.working_dir),
            launch_digest: digests.launch,
            digest_algorithm: Some(digests.algorithm),
            plugin: thalamus_holder::record::PluginEntry {
                digest: digests.plugin,
                protocols_in_use: [crate::pi_head::open::plugin_protocol()]
                    .into_iter()
                    .collect(),
                ..Default::default()
            },
            // Unlike a listed head, the name in this namespace is the runner key.
            pi: Some(thalamus_holder::record::PiEntry {
                head: request.key.clone(),
                session_file: held.session_file,
                launch_token_hash: generation.hash.clone(),
            }),
            plugin_link: Some(super::plugin_link()),
            control: None,
            inventory: None,
            rpc: true,
            term_grace: None,
            stderr: Some(thalamus_holder::process::StderrLog {
                path: held.stderr_log,
                limit: held.stderr_limit,
            }),
        };
        if generation.state.borrow().phase == Phase::Retired {
            return Err("launch abandoned before starting its holder".into());
        }
        super::note_files(settings, hold.as_ref(), &spec.host_id)?;
        let found = super::spawn_holder(settings, &hosted, &spec, catalog.paths).await?;
        let found = generation.holder.get_or_init(|| found);
        let (send, events) = super::held_events();
        let answer = super::plugin_answerer(settings, generation.id(), &request.key);
        let hash = generation.hash.clone();
        let plugin: thalamus_holder::attached::PluginAnswerer =
            Arc::new(move |path, headers, value| {
                if path == crate::bridge::shim_v4::PI_OPEN
                    && !value["launch"]
                        .as_str()
                        .is_some_and(|token| crate::pi_head::launch_hash(token) == hash)
                {
                    return Box::pin(async { (401, json!({"error":"pi_head_not_hosted"})) });
                }
                answer(path, headers, value)
            });
        let attached = Attached::attach(
            &settings.secrets,
            found,
            settings.generation,
            self.attach_within.min(settings.hello_wait),
            send,
            Some(plugin),
            settings.compat.as_ref(),
        )
        .await?;

        let attached = Arc::new(attached);
        self.install_rpc(generation, attached.clone(), events);
        Ok(attached)
    }

    fn install_rpc(
        &self,
        generation: &Generation,
        attached: Arc<Attached>,
        events: tokio::sync::mpsc::UnboundedReceiver<super::HeldEvent>,
    ) {
        let rpc = super::held_rpc(
            &generation.request.key,
            attached.clone(),
            events,
            generation.broken_stdin.clone(),
        );
        let _ = self.settings.host.host_pi_hashed_identity(
            generation.id(),
            generation.request.paths.session_file.clone(),
            rpc.clone(),
            attached
                .record
                .host
                .as_ref()
                .map(|host| host.identity.clone()),
        );
        let _ = generation.rpc.set(rpc);
    }

    async fn reattach_to_stop(&self, found: &HolderRecord) -> Option<Arc<Attached>> {
        if !holder_live(found) {
            return None;
        }
        let settings = &self.settings;
        let (events, _discard) = tokio::sync::mpsc::unbounded_channel();
        Attached::attach(
            &settings.secrets,
            found,
            settings.generation,
            settings.hello_wait,
            events,
            None,
            settings.compat.as_ref(),
        )
        .await
        .ok()
        .map(Arc::new)
    }
}
