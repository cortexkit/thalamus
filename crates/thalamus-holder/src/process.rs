//! The holder process: launched by the module, it launches the keeper and the host, serves
//! the control protocol, and ends when its host ends.
//!
//! Its main thread waits for the release, launches the keeper (from the main thread: on
//! Linux the keeper's parent-death signal follows the thread that launched it, and the main
//! thread lives as long as the holder), and only then starts the async runtime that serves
//! the control listener, the plugin listener and the host's event stream.

use super::host_calls::{ControlSpec, HostControl};
use super::host_log::{HostLog, HOST_LOG_BYTES};
use super::ops::{NewOp, OpRefusal, OpTable};
use super::overrides;
use super::plugin::{PluginAnswer, PluginLink};
use super::protocol::{self, code, ExitNotice, FromHolder, OpRecord, OpState, ToHolder};
use super::record::{self, ExitReason, HolderRecord, HostEntry, KeeperEntry, RecordWriter};
use super::rpc::{Rpc, Written};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, VecDeque};
use std::io::{self, BufRead, Write};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use thalamus_harness::process_identity::{
    current_uid, proven_gone, read_identity, ProcessIdentity,
};
#[cfg(unix)]
use thalamus_harness::process_identity::{signal_process, KILL, TERM};
#[cfg(unix)]
use thalamus_host_supervisor::{Environment, OwnerWatch, PreparedWatch, WatchOptions};
use tokio::io::BufReader;
use tokio::sync::mpsc;

#[cfg(windows)]
mod windows;
#[cfg(windows)]
pub use windows::keeper_entry as windows_keeper_entry;
#[cfg(windows)]
use windows::{launch_host, OwnerWatch};

/// How often the holder looks at its keeper and host. A host's exit, and a keeper's, is
/// acted on within this long of the moment it happened, well inside
/// [`thalamus_host_supervisor::NOTICE_MARGIN`].
pub(crate) const WATCH_POLL: Duration = Duration::from_millis(50);

/// How long after its host's end the holder waits, at most, for the copies of the host's
/// output to finish before it exits.
///
/// The copies run on threads (and, for a host that speaks line records, a task) that read
/// the host's pipes, while the host's end is known from its keeper. When the holder exits it
/// takes the copies with it, so what the host wrote just before it ended (often what says
/// why it ended) would be lost if a copy hadn't caught up. A pipe ends only once every
/// process holding it is gone, and a process the host started may hold it for good, so the
/// wait is bounded. The wait runs alongside the holder's wait for its keeper, from the
/// moment the host's end is known, so a holder whose copies are done leaves no later.
///
/// The bound is the room the module's stop arithmetic leaves between a host's end and its
/// holder being gone, `thalamus_host_supervisor::REAP_MARGIN` plus `NOTICE_MARGIN`
/// (`opencode2::STOP_WITHIN`, and the hosted Pi's sum beside it in `wire.rs`), less the two
/// polls that can pass before the holder acts: one [`WATCH_POLL`] until it learns of the
/// host's end, one [`OUTPUT_POLL`] until it sees the bound has passed. So a holder still
/// waiting for a copy at the bound is gone within that room, not just after it.
pub(crate) const OUTPUT_BOUND: Duration = thalamus_host_supervisor::REAP_MARGIN
    .saturating_add(thalamus_host_supervisor::NOTICE_MARGIN)
    .saturating_sub(WATCH_POLL)
    .saturating_sub(OUTPUT_POLL);

/// How often the holder looks whether the copies of its host's output have finished, while
/// it waits for them before it exits: short, so a copy finishing barely delays the exit.
const OUTPUT_POLL: Duration = Duration::from_millis(10);

/// With no module instance attached for this long, the holder stops its host and exits:
/// the backstop for a restart whose new instance never attaches. The daemon ends the whole
/// containment on every terminal stop, so this only matters when it doesn't.
pub(crate) const ORPHAN_BOUND: Duration = Duration::from_secs(15 * 60);

/// The largest event text of a host with a control listener the holder forwards, in UTF-8
/// bytes (`String::len`): 1 MiB.
///
/// No single host event may overflow the control line it travels on
/// ([`protocol::MAX_LINE`]). The events of a host with a control listener (OpenCode 2's
/// server-sent events) have no bound of their own, so one larger than this is replaced by a
/// catch-up notice: the instance reads that session's state when its identity is known,
/// or the host's state in full otherwise. A line-record host's lines (Pi's) need no such
/// rule: they reach the holder already cut to [`super::rpc::RECORD_KEEP`] input bytes,
/// one byte more than the module's reader keeps whole, so an over-long line remains
/// visible as one. Lossy UTF-8 conversion may triple that prefix's text bytes; even
/// its worst JSON encoding fits [`protocol::MAX_LINE`].
pub const EVENT_BYTES: usize = 1 << 20;

#[derive(Clone, Debug, PartialEq)]
enum Event {
    Data(String),
    SessionCatchUp(String),
}

impl From<String> for Event {
    fn from(data: String) -> Self {
        Self::Data(data)
    }
}

impl From<&str> for Event {
    fn from(data: &str) -> Self {
        Self::Data(data.into())
    }
}

impl Event {
    fn len(&self) -> usize {
        match self {
            Self::Data(data) | Self::SessionCatchUp(data) => data.len(),
        }
    }
}

/// Discard an oversized body, preserving its session only when all the supported
/// session-id locations agree. An unknown or conflicting identity needs global recovery.
fn forwardable(event: Option<String>) -> Option<Event> {
    match event {
        Some(data) if data.len() > EVENT_BYTES => {
            if let Some(session) = oversized_session(&data) {
                log_line!(
                    "holder_event_too_large: {} bytes; session={}; sent as a session catch-up",
                    data.len(),
                    session
                );
                return Some(Event::SessionCatchUp(session));
            }
            log_line!(
                "holder_event_too_large: {} bytes; sent as a catch-up",
                data.len()
            );
            None
        }
        event => event.map(Event::Data),
    }
}

fn oversized_session(data: &str) -> Option<String> {
    let event: serde_json::Value = serde_json::from_str(data).ok()?;
    let mut session = None;
    for value in [
        event.get("data").and_then(|data| data.get("sessionID")),
        event
            .get("properties")
            .and_then(|data| data.get("sessionID")),
        event.get("sessionID"),
    ]
    .into_iter()
    .flatten()
    {
        // A catch-up must remain small, and its identity is also written to the log.
        let id = value
            .as_str()
            .filter(|id| !id.is_empty() && id.len() <= 1024 && !id.chars().any(char::is_control))?;
        if session.is_some_and(|prior| prior != id) {
            return None;
        }
        session = Some(id);
    }
    session.map(str::to_owned)
}

/// The holder's exit status when its watcher ended by a panic: 70, the usual status for
/// an internal software error (`EX_SOFTWARE` in `sysexits.h`).
const WATCHER_LOST_EXIT: i32 = 70;

/// [`ORPHAN_BOUND`], or the test override's.
fn orphan_bound() -> Duration {
    overrides::get()
        .orphan_ms
        .map_or(ORPHAN_BOUND, Duration::from_millis)
}

/// At most this many host events are kept for an instance to resume from, also subject to
/// [`EVENT_BUFFER_BYTES`]. The count bounds bookkeeping even for empty events and breaks.
pub(crate) const EVENT_BUFFER: usize = 4096;

/// At most 32 MiB of event text is kept for an instance to resume from: the sum of the
/// retained strings' UTF-8 byte lengths (`String::len`), with zero for a stream break.
/// [`EVENT_BUFFER`] bounds bookkeeping; this limit bounds retained text memory. The newest
/// event always stays, even if it alone exceeds the byte budget (possible in tests).
/// An encoded control line can be several times longer because of JSON escaping: that
/// per-line bound is [`protocol::MAX_LINE`]'s, kept by [`EVENT_BYTES`] for control-listener
/// events and [`super::rpc::RECORD_KEEP`] for line-record hosts.
pub(crate) const EVENT_BUFFER_BYTES: usize = 32 << 20;

/// The launch spec the module hands its holder: one JSON line on the holder's stdin.
#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct HolderSpec {
    pub control_secret: String,
    pub host_id: String,
    /// The holders folder: the record, logs and stop report live here, never the secret.
    pub dir: PathBuf,
    pub kind: String,
    pub program: PathBuf,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// Start the host from `env` alone rather than the holder's own environment.
    #[serde(default)]
    pub env_clear: bool,
    #[serde(default)]
    pub cwd: Option<PathBuf>,
    /// Where the host's plugin finds the holder's plugin listener and its token.
    #[serde(default)]
    pub plugin_link: Option<PluginLink>,
    /// How the holder reaches the host's own control listener.
    #[serde(default)]
    pub control: Option<ControlSpec>,
    /// The host's inventory record, written once the host announced its listener, or once
    /// it runs for a host that announces none.
    #[serde(default)]
    pub inventory: Option<InventorySpec>,
    /// The host speaks line records on its stdin and stdout (Pi in RPC mode): the holder
    /// owns both pipes ([`super::rpc`]). Each stdout record is cut to
    /// [`super::rpc::RECORD_KEEP`] input bytes before lossy UTF-8 conversion, then retained
    /// under both [`EVENT_BUFFER`] and [`EVENT_BUFFER_BYTES`].
    #[serde(default)]
    pub rpc: bool,
    /// Allow this long after SIGTERM before the keeper's forced ladder. Not for RPC hosts.
    #[serde(default)]
    pub term_grace: Option<Duration>,
    /// The hosted Pi head the host is: set in its environment as `THALAMUS_MANAGED_HEAD`,
    /// the marker its extension never removes.
    #[serde(default)]
    pub managed_head: Option<String>,
    /// Where the host's stderr goes, capped, instead of the holder's host log.
    #[serde(default)]
    pub stderr: Option<StderrLog>,
}

/// A host's stderr log, kept to its first `limit` bytes; the rest is read and dropped, so the
/// host never waits on a full pipe.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StderrLog {
    pub path: PathBuf,
    pub limit: usize,
}

/// The variable naming a hosted Pi head in its own environment.
pub(crate) const MANAGED_HEAD_VARIABLE: &str = "THALAMUS_MANAGED_HEAD";

/// A host's record in its launcher's own inventory (OpenCode 2's `hosts/` folder), which
/// every build, earlier ones included, reads before it starts a host on the same state. The
/// holder writes it, owner-only, once the host has announced the port it listens on, naming
/// itself as the host's owner, so a start that finds the holder alive never reports the
/// host as an orphan; it removes the record once the host is proven gone.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct InventorySpec {
    pub path: PathBuf,
    /// The record. The holder sets `process` to the host's identity, `owner` to its own,
    /// `port` to the announced port, and replaces `{port}` in each of `arguments`.
    pub record: serde_json::Value,
}

/// The record `spec` asks for, completed with the host, its owner and, for a host that
/// announced one, its port.
fn inventory_record(
    spec: &InventorySpec,
    host: &ProcessIdentity,
    owner: &ProcessIdentity,
    port: Option<u16>,
) -> serde_json::Value {
    let mut record = spec.record.clone();
    record["process"] = serde_json::to_value(host).unwrap_or_default();
    record["owner"] = serde_json::to_value(owner).unwrap_or_default();
    let Some(port) = port else {
        return record;
    };
    record["port"] = serde_json::json!(port);
    if let Some(arguments) = record["arguments"].as_array_mut() {
        for argument in arguments {
            if let Some(text) = argument.as_str() {
                *argument = serde_json::json!(text.replace("{port}", &port.to_string()));
            }
        }
    }
    record
}

/// The holder's announcement on its stdout once it listens.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Ready {
    pub control_endpoint: String,
}

/// The module's release, on the holder's stdin after the spec.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Release {
    pub release: bool,
}

pub(crate) fn run(secret_env: &[&str]) -> i32 {
    match run_inner(secret_env) {
        Ok(code) => code,
        Err(error) => {
            log_line!("holder_failed: {error}");
            1
        }
    }
}

fn run_inner(secret_env: &[&str]) -> io::Result<i32> {
    let stdin = io::stdin();
    let mut lines = stdin.lock().lines();
    let spec: HolderSpec = match lines.next() {
        Some(line) => serde_json::from_str(&line?).map_err(io::Error::other)?,
        None => return Err(io::Error::other("no launch spec on stdin")),
    };
    if spec.rpc && spec.term_grace.is_some() {
        return Err(io::Error::other(
            "rpc and term_grace cannot be set together",
        ));
    }
    if !record::valid_host_id(&spec.host_id) {
        return Err(io::Error::other(format!(
            "invalid host id {:?}",
            spec.host_id
        )));
    }
    let secret = super::secret::validate(spec.control_secret.as_bytes())?;
    let listener = std::net::TcpListener::bind(("127.0.0.1", 0))?;
    let ready = Ready {
        control_endpoint: listener.local_addr()?.to_string(),
    };
    {
        let mut stdout = io::stdout().lock();
        writeln!(stdout, "{}", serde_json::to_string(&ready)?)?;
        stdout.flush()?;
    }
    // Nothing runs until the module has written the first record and released us. Its
    // stdin ending first means it died before it did: launch nothing and leave.
    let released = matches!(
        lines.next(),
        Some(Ok(line)) if serde_json::from_str::<Release>(&line).is_ok_and(|r| r.release)
    );
    drop(lines);
    if !released {
        log_line!("holder_not_released: the module's release never came");
        return Ok(0);
    }
    let path = record::record_path(&spec.dir, &spec.host_id);
    let first = record::read_record(&path)?
        .ok_or_else(|| io::Error::other("the module wrote no record before the release"))?;
    if first.holder.identity.pid != std::process::id() {
        return Err(io::Error::other("the record names another holder"));
    }
    let writer = RecordWriter::new(path, first);
    #[cfg(all(unix, feature = "test-support", debug_assertions))]
    super::request_recorder::arm(spec.dir.parent().unwrap_or(&spec.dir));
    #[cfg(all(unix, feature = "test-support", debug_assertions))]
    super::grant_witness::arm(spec.dir.parent().unwrap_or(&spec.dir));
    // The plugin's listener and token, stable for the host's life: the host's plugin reads
    // them from its environment once, and every later module instance is reached through
    // them.
    let plugin = match &spec.plugin_link {
        Some(_) => Some((
            std::net::TcpListener::bind(("127.0.0.1", 0))?,
            super::secret::random_hex(32),
        )),
        None => None,
    };
    let plugin_env = match &plugin {
        Some((listener, token)) => {
            Some((format!("http://{}", listener.local_addr()?), token.clone()))
        }
        None => None,
    };
    // The host-call listener, for a host with a control listener of its own: the one way
    // a module instance calls it.
    let proxy = match &spec.control {
        Some(_) => Some(std::net::TcpListener::bind(("127.0.0.1", 0))?),
        None => None,
    };
    let mut launched = launch_host(&spec, &writer, plugin_env, secret_env)?;
    overrides::pause("holder:after_start");
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            launched.stop_if_keeper_lost(&writer, &error);
            return Err(error);
        }
    };
    let result = runtime.block_on(serve(
        spec, writer, secret, listener, launched, plugin, proxy,
    ));
    // The keeper and output have already had their own waits in serve. Dropping the
    // runtime normally would still join its workers indefinitely, including a worker
    // blocked while cleaning up an attachment. Give the workers a short chance to
    // finish, then let the holder process exit even if one hasn't returned.
    runtime.shutdown_timeout(Duration::from_millis(100));
    result
}

/// A pipe holding `token`, for the host to inherit: its read end, numbered 3 or above and
/// left open across exec, so the keeper and then the host inherit it. The write end is
/// closed once the token is in, so the plugin reads the token to the pipe's end. The holder
/// starts no other child, so no other process can inherit it.
#[cfg(unix)]
fn token_pipe(token: &str) -> io::Result<std::os::fd::OwnedFd> {
    use std::os::fd::{AsFd, OwnedFd};
    // A pipe buffers at least 512 bytes (PIPE_BUF), so a token this short is written in
    // full before anyone reads.
    if token.is_empty() || token.len() > 512 {
        return Err(io::Error::other("the plugin token must be 1 to 512 bytes"));
    }
    let (reader, mut writer) = io::pipe()?;
    writer.write_all(token.as_bytes())?;
    drop(writer);
    let reader: OwnedFd = reader.into();
    let inherited = rustix::io::fcntl_dupfd_cloexec(reader.as_fd(), 3)?;
    rustix::io::fcntl_setfd(inherited.as_fd(), rustix::io::FdFlags::empty())?;
    Ok(inherited)
}

/// A child's identity, read while it can't be reaped by anyone but its parent, so its pid
/// names it; it must belong to this user.
#[cfg(unix)]
fn capture(pid: u32) -> io::Result<ProcessIdentity> {
    let identity = read_identity(pid)
        .map_err(io::Error::other)?
        .ok_or_else(|| io::Error::other(format!("process {pid} is gone before its record")))?;
    if identity.uid != current_uid().map_err(io::Error::other)? {
        return Err(io::Error::other(format!(
            "process {pid} belongs to another user"
        )));
    }
    Ok(identity)
}

/// What [`launch_host`] started.
struct LaunchedHost {
    watch: OwnerWatch,
    control: Option<HostControl>,
    /// The host's stdin and stdout, for a host that speaks line records on them.
    rpc: Option<(std::process::ChildStdin, std::process::ChildStdout)>,
    /// The copies of the host's output started so far ([`Follower`]).
    followers: Vec<(&'static str, Follower)>,
    #[cfg(target_os = "linux")]
    host_pin: HostPin,
}

/// A copy of one of the host's output streams (into its log, or into events for a host that
/// speaks line records), running until the stream ends. The holder keeps every one so that
/// it leaves only once they have copied what the host wrote before it ended
/// ([`OUTPUT_BOUND`]).
enum Follower {
    Thread(std::thread::JoinHandle<()>),
    Task(tokio::task::JoinHandle<()>),
}

impl Follower {
    fn is_finished(&self) -> bool {
        match self {
            Self::Thread(thread) => thread.is_finished(),
            Self::Task(task) => task.is_finished(),
        }
    }
}

/// The host held by a pidfd opened while its keeper held it unreaped, verified against its
/// recorded identity, or why it couldn't be. The only way the holder signals its host
/// itself on Linux, for a polite stop or once its keeper has died ([`Holder::keeper_lost`]).
#[cfg(target_os = "linux")]
type HostPin = Pin<thalamus_harness::process_identity::PinnedProcess>;

/// How a host whose keeper died may be signalled, by what pinned it (`P`).
///
/// The two ways to have no pin differ in what the holder knows. A system that offers no
/// pidfd at all is where macOS always is: no process can be pinned, and the identity
/// re-check before a pid signal is the best there is, so the holder falls back to it. Were
/// it to send nothing there, a keeper loss would leave a host nothing stops, and the
/// module can't start another while it isn't proven gone. A handle that opened but didn't
/// verify, or failed another way, says the pid may already name a different process, so
/// the holder sends nothing at all.
#[cfg(target_os = "linux")]
enum Pin<P> {
    Pinned(P),
    /// This system has no handle to offer; the reason, for the log.
    NoHandle(String),
    /// No trustworthy handle; the reason, for the log.
    Refused(String),
}

#[cfg(target_os = "linux")]
impl HostPin {
    fn open(host: &ProcessIdentity) -> Self {
        use thalamus_harness::process_identity::{PinError, PinnedProcess};
        match PinnedProcess::open(host) {
            Ok(pinned) => Self::Pinned(pinned),
            Err(error @ PinError::Unavailable(_)) => {
                log_line!(
                    "holder_host_unpinned: {error}; after a keeper loss the host is signalled by its pid, re-checked"
                );
                Self::NoHandle(error.to_string())
            }
            Err(error) => Self::Refused(error.to_string()),
        }
    }
}

/// Launch the keeper, then the host under it, recording each before the next step: the
/// keeper before it forks the host, the host before it runs. Runs on the main thread.
/// `plugin` is the plugin listener's address and token for the host's environment.
#[cfg(unix)]
fn launch_host(
    spec: &HolderSpec,
    writer: &RecordWriter,
    plugin: Option<(String, String)>,
    secret_env: &[&str],
) -> io::Result<LaunchedHost> {
    let mut command = std::process::Command::new(&spec.program);
    command.args(&spec.args);
    if spec.env_clear {
        command.env_clear();
    }
    command.envs(&spec.env);
    super::isolate_environment(&mut command);
    if let Some(head) = &spec.managed_head {
        command.env(MANAGED_HEAD_VARIABLE, head);
    }
    let mut inherited = Vec::new();
    if let (Some(link), Some((url, token))) = (&spec.plugin_link, &plugin) {
        command.envs(link.addresses(url));
        match &link.token_fd_variable {
            _ if link.withhold_token => {}
            Some(variable) => {
                use std::os::fd::AsRawFd;
                let pipe = token_pipe(token)?;
                command.env(variable, pipe.as_raw_fd().to_string());
                inherited.push(pipe);
            }
            None => {
                command.env(&link.token_variable, token);
            }
        }
    }
    // The host's password is made here and never leaves the holder and the host.
    let password = spec.control.as_ref().map(|control| {
        let password = super::secret::random_hex(32);
        command.env(&control.password_variable, &password);
        password
    });
    let secrets = super::host_log::launch_masks(
        &spec.env,
        secret_env,
        plugin.as_ref().map(|(_, token)| token.as_str()),
        spec.control
            .as_ref()
            .zip(password.as_deref())
            .map(|(c, p)| (c.username.as_str(), p)),
    );
    if let Some(cwd) = &spec.cwd {
        command.current_dir(cwd);
    }
    let log = {
        let path = record::host_log_path(&spec.dir, &spec.host_id);
        let (file, kept) = record::open_launch_log(&path)?;
        if let Some(error) = kept {
            log_line!(
                "holder_host_log_not_rotated: {}: {error}; appending to it",
                path.display()
            );
        }
        HostLog::new(file, HOST_LOG_BYTES, secrets.clone())
    };
    // The host's own stdio: the holder's stdout and stderr are the module's pipe and log,
    // which the host must never hold. Both of the host's are pipes the holder reads: a host
    // with a control listener announces it on its stdout, a host that speaks line records
    // has both its stdin and stdout piped to the holder, and whatever else the host writes
    // reaches its log only through the holder's masked, capped copy.
    command
        .stdin(if spec.rpc {
            std::process::Stdio::piped()
        } else {
            std::process::Stdio::null()
        })
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    let executable = thalamus_host_supervisor::self_executable()?;
    let identity = thalamus_host_supervisor::module_build_identity()?;
    let options = WatchOptions {
        stop_report: Some(record::stop_report_path(&spec.dir, &spec.host_id)),
        keeper: true,
    };
    let environment = if spec.env_clear {
        Environment::Clear
    } else {
        Environment::Inherit
    };
    let inherited_fds: Vec<i32> = {
        use std::os::fd::AsRawFd;
        inherited.iter().map(AsRawFd::as_raw_fd).collect()
    };
    let prepared = PreparedWatch::install_with(
        &mut command,
        &executable,
        identity,
        &inherited_fds,
        environment,
        &options,
    )?;
    let mut keeper = command.spawn()?;
    // Only the keeper, and the host after it, keep the plugin's token pipe.
    drop(inherited);
    let output = keeper.stdout.take();
    let input = keeper.stdin.take();
    let mut followers = Vec::new();
    match (keeper.stderr.take(), &spec.stderr) {
        (Some(stderr), Some(own)) => {
            let file = {
                let mut options = std::fs::OpenOptions::new();
                options.create(true).write(true).truncate(true);
                #[cfg(unix)]
                {
                    use std::os::unix::fs::OpenOptionsExt;
                    options.mode(0o600);
                }
                options.open(&own.path)?
            };
            let copy =
                HostLog::stderr(file, own.limit, secrets).follow(stderr, "stderr", |_| {})?;
            followers.push(("stderr", Follower::Thread(copy)));
        }
        (Some(stderr), None) => {
            let copy = log.follow(stderr, "stderr", |_| {})?;
            followers.push(("stderr", Follower::Thread(copy)));
        }
        (None, _) => {}
    }
    let mut watch = prepared.finish_keeper(keeper)?;
    let keeper = capture(
        watch
            .supervisor_pid()
            .ok_or_else(|| io::Error::other("the keeper has no pid"))?,
    )?;
    overrides::pause("holder:before_keeper_record");
    writer.update(|record| {
        record.keeper = Some(KeeperEntry {
            identity: keeper,
            protocol: super::KEEPER_PROTOCOL.into(),
        })
    })?;
    overrides::pause("holder:after_keeper_record");
    let host = capture(watch.fork_host()?)?;
    // Opened now, while the keeper holds the host forked and unreaped, so its pid still
    // names it.
    #[cfg(target_os = "linux")]
    let host_pin = HostPin::open(&host);
    #[cfg(all(feature = "test-support", debug_assertions))]
    let started = host.clone();
    overrides::pause("holder:after_host_capture");
    writer.update(|record| {
        record.host = Some(HostEntry {
            identity: host,
            kind: spec.kind.clone(),
            launched_at_ms: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .ok()
                .and_then(|elapsed| u64::try_from(elapsed.as_millis()).ok()),
        })
    })?;
    overrides::pause("holder:after_host_record");
    #[cfg(all(feature = "test-support", debug_assertions))]
    super::request_recorder::lifecycle("HOST_START", 0, Some(&started));
    let mut launched = LaunchedHost {
        watch,
        control: None,
        rpc: None,
        followers,
        #[cfg(target_os = "linux")]
        host_pin,
    };
    let started = (|| -> io::Result<()> {
        launched.watch.start()?;
        if spec.rpc {
            let (Some(input), Some(output)) = (input, output) else {
                return Err(io::Error::other(
                    "the host's stdin and stdout were not piped",
                ));
            };
            launched.rpc = Some((input, output));
            return Ok(());
        }
        launched.control = match (&spec.control, output, password) {
            (Some(control), Some(output), Some(password)) => {
                let (control, copy) =
                    HostControl::follow(output, &log, &control.username, &password)?;
                launched.followers.push(("stdout", Follower::Thread(copy)));
                Some(control)
            }
            (_, Some(output), _) => {
                let copy = log.follow(output, "stdout", |_| {})?;
                launched.followers.push(("stdout", Follower::Thread(copy)));
                None
            }
            _ => None,
        };
        Ok(())
    })();
    if let Err(error) = started {
        launched.stop_if_keeper_lost(writer, &error);
        return Err(error);
    }
    Ok(launched)
}

impl LaunchedHost {
    /// Make sure a failed start leaves no host running that nothing can stop.
    ///
    /// Once the keeper has been told to let the host run, the host may be running. While
    /// the keeper lives, a holder that exits is no danger: the keeper sees its holder go and
    /// stops the host. But the holder watches its keeper only once it serves, so a keeper
    /// that died during the start (killed after it let the host run and before its
    /// acknowledgement arrived, say) would leave the host running with no keeper and, once
    /// the holder exits on the failure, no holder: nothing would ever stop it, and the
    /// module could start no other host for the id while it runs. So when the keeper is
    /// gone, or its state can't be read, the holder stops the host itself, the way
    /// [`Holder::keeper_lost`] does, and records the end as `keeper_lost` before it exits.
    #[cfg(unix)]
    fn stop_if_keeper_lost(&mut self, writer: &RecordWriter, failure: &io::Error) {
        let Some(host) = writer.snapshot().host.map(|host| host.identity) else {
            return;
        };
        let keeper = match self.watch.supervisor_exit() {
            Ok(None) => return,
            Ok(Some(status)) => format!("exited ({status})"),
            Err(error) => format!("can't be read ({error})"),
        };
        log_line!(
            "holder_start_keeper_lost: the start failed ({failure}) and the keeper {keeper}; the holder stops host {} itself",
            host.pid
        );
        // The same ladder as the keeper's and as `Holder::keeper_lost`: SIGTERM, SIGKILL after
        // the keeper's grace, then the margin within which whatever now parents the host
        // reaps it.
        if self.signal_lost_host(&host, TERM) {
            std::thread::sleep(thalamus_host_supervisor::KEEPER_GRACE);
            if !proven_gone(&host) {
                self.signal_lost_host(&host, KILL);
            }
            let deadline = Instant::now() + thalamus_host_supervisor::REAP_MARGIN;
            while !proven_gone(&host) && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(20));
            }
        }
        if !proven_gone(&host) {
            log_line!("holder_start_host_not_proven_gone: host {}", host.pid);
        }
        if let Err(error) = writer.update(|record| {
            record.stopped = true;
            record.exit_reason = Some(ExitReason::KeeperLost);
            record.exit_status = None;
        }) {
            log_line!("holder_record_write_failed: {error}");
        }
    }

    #[cfg(windows)]
    fn stop_if_keeper_lost(&mut self, _writer: &RecordWriter, _failure: &io::Error) {
        // Releasing the pipes asks the keeper to stop its job. If the keeper already
        // exited, its last job handle closed and Windows is tearing down the host.
        drop(self.rpc.take());
        self.watch.close_owner();
    }

    /// Signal the host after its keeper died: whether it could be signalled.
    #[cfg(target_os = "linux")]
    fn signal_lost_host(&self, host: &ProcessIdentity, signal: i32) -> bool {
        signal_lost(&self.host_pin, host, signal)
    }

    /// Signal the host after its keeper died: by its pid, after re-checking its identity, on
    /// a system with no process handles ([`Holder::signal_lost_host`]).
    #[cfg(target_os = "macos")]
    fn signal_lost_host(&self, host: &ProcessIdentity, signal: i32) -> bool {
        let _ = signal_process(host, signal);
        true
    }
}

/// The instance attached now.
struct Attached {
    connection: u64,
    generation: u64,
    sender: mpsc::UnboundedSender<Outgoing>,
    events: Option<super::events::Sender<FromHolder>>,
    /// It asked for the host's events; each new one goes to it.
    subscribed: bool,
}

impl Attached {
    fn send_event(&self, message: FromHolder) {
        if let Some(events) = &self.events {
            let (next, bytes) = match &message {
                FromHolder::Event { position, data } => (*position, data.capacity()),
                FromHolder::CatchUp {
                    next,
                    reason,
                    session_id,
                } => (
                    *next,
                    reason.capacity() + session_id.as_ref().map_or(0, String::capacity),
                ),
                _ => unreachable!("only event messages use the event queue"),
            };
            events.offer(message, bytes, || FromHolder::CatchUp {
                next,
                reason: "attachment_overflow".into(),
                session_id: None,
            });
        } else {
            let _ = self.sender.send(message.into());
        }
    }
}

enum Outgoing {
    Message(FromHolder),
    // The queue holds no body copy. Keep its slot until the queue entry is read or
    // dropped, even if the HTTP caller has already disconnected.
    Plugin(u64, Arc<super::limits::Reservation>),
}

impl From<FromHolder> for Outgoing {
    fn from(message: FromHolder) -> Self {
        Self::Message(message)
    }
}

/// A plugin request waiting for the attached instance's answer.
struct PendingPlugin {
    /// The generation it was last sent to; only that generation's answer is taken.
    generation: u64,
    request: FromHolder,
    reply: tokio::sync::oneshot::Sender<PluginAnswer>,
    reservation: Arc<super::limits::Reservation>,
}

pub(super) struct PluginWait<'a> {
    holder: &'a Holder,
    id: u64,
    answer: tokio::sync::oneshot::Receiver<PluginAnswer>,
}

impl PluginWait<'_> {
    pub(super) async fn receive(mut self) -> Option<PluginAnswer> {
        (&mut self.answer).await.ok()
    }
}

impl Drop for PluginWait<'_> {
    fn drop(&mut self) {
        self.holder.state().plugin_pending.remove(&self.id);
    }
}

#[derive(Default)]
struct State {
    /// Which step of a stop is under way, for the holder's log line at the host's end:
    /// `stdin` or `term` (the host's own orderly shutdown was asked for), `forced_ladder`
    /// (the keeper was asked to signal it), or `keeper_lost_ladder` (the keeper died on
    /// its own, so the holder signals the host itself, [`Holder::keeper_lost`]). None while
    /// no stop was asked for, so an end then is logged as unexpected.
    stop_phase: Option<&'static str>,
    attached: Option<Attached>,
    /// The host's end, from the moment it ended. It is holder state, not a message in one
    /// connection's queue: a connection that closes with the notice still queued loses
    /// nothing, every later `welcome` and `describe` carries it, and the holder exits once
    /// an attachment has been written it.
    exit: Option<ExitNotice>,
    /// Why the holder is ending its host, once it decided to.
    stopping: Option<ExitReason>,
    /// The host has ended; the holder exits once its notice is delivered.
    ended: bool,
    /// When the holder learnt of the host's end, which starts [`OUTPUT_BOUND`].
    ended_at: Option<Instant>,
    /// Since when no instance is attached; `None` while one is.
    detached_since: Option<Instant>,
    next_connection: u64,
    /// The host's latest events, by position, bounded by [`EVENT_BUFFER`] records and
    /// [`EVENT_BUFFER_BYTES`] text bytes, except that the newest event always stays.
    /// `None` marks a break in the holder's stream and costs no text bytes.
    events: VecDeque<(u64, Option<Event>)>,
    /// The retained event text and scoped catch-up identities' UTF-8 byte lengths.
    event_bytes: usize,
    /// The position the next event takes; positions start at 1.
    next_position: u64,
    plugin_pending: BTreeMap<u64, PendingPlugin>,
    next_plugin: u64,
}

impl State {
    fn buffer_event(&mut self, data: Option<Event>, limits: &overrides::Override) -> u64 {
        let position = self.next_position;
        self.next_position += 1;
        self.event_bytes += data.as_ref().map_or(0, Event::len);
        self.events.push_back((position, data));
        while self.events.len() > 1
            && (self.events.len() > limits.event_buffer.unwrap_or(EVENT_BUFFER)
                || self.event_bytes > limits.event_buffer_bytes.unwrap_or(EVENT_BUFFER_BYTES))
        {
            if let Some((_, data)) = self.events.pop_front() {
                self.event_bytes -= data.as_ref().map_or(0, Event::len);
            }
        }
        position
    }

    fn resume_events(&self, from: Option<u64>) -> Vec<FromHolder> {
        let oldest = self
            .events
            .front()
            .map_or(self.next_position, |(position, _)| *position);
        let mut messages = Vec::new();
        let after = match from {
            None => {
                messages.push(FromHolder::CatchUp {
                    next: oldest,
                    reason: "fresh".into(),
                    session_id: None,
                });
                0
            }
            Some(from) if from + 1 < oldest => {
                messages.push(FromHolder::CatchUp {
                    next: oldest,
                    reason: "evicted".into(),
                    session_id: None,
                });
                0
            }
            Some(from) => from,
        };
        messages.extend(
            self.events
                .iter()
                .filter(|(position, _)| *position > after)
                .map(|(position, data)| event_message(*position, data.clone())),
        );
        messages
    }
}

pub(super) struct Holder {
    /// How long a stop waits, after its own SIGTERM to the host, before it asks the keeper
    /// for the forced ladder ([`HolderSpec::term_grace`]). None for a host that gets no
    /// such phase.
    #[cfg(unix)]
    term_grace: Option<Duration>,
    /// Woken when the host has ended, so a stop's wait for it ends at once.
    host_end: tokio::sync::Notify,
    host_id: String,
    secret: String,
    writer: RecordWriter,
    watch: Mutex<OwnerWatch>,
    state: Mutex<State>,
    /// Signalled once the holder may exit.
    done: tokio::sync::Notify,
    control: Option<HostControl>,
    /// The host's stdin, for a host that speaks line records.
    rpc: Option<Arc<Rpc>>,
    /// The copies of the host's output, waited for before the holder exits
    /// ([`OUTPUT_BOUND`]).
    followers: Mutex<Vec<(&'static str, Follower)>>,
    #[cfg(target_os = "linux")]
    host_pin: HostPin,
    /// The host-call listener's grants, for a host with a control listener.
    proxy: Option<Arc<super::proxy::Proxy>>,
    /// The host's inventory record, for a launcher that keeps one.
    inventory: Option<InventorySpec>,
    ops: Mutex<OpTable>,
    /// Control connections that haven't yet proven they hold the secret.
    /// Signalled whenever an op record changes.
    ops_changed: tokio::sync::Notify,
}

/// Send `signal` to a host whose keeper died, as `pin` allows ([`Pin`]): through `send` on
/// a verified descriptor, by its re-checked pid through `by_pid` on a system with none,
/// and not at all when the handle didn't verify. Whether a signal could be sent.
#[cfg(target_os = "linux")]
fn signal_pinned<P, E: std::fmt::Display>(
    pin: &Pin<P>,
    signal: i32,
    send: impl FnOnce(&P, i32) -> Result<bool, E>,
    by_pid: impl FnOnce(i32),
) -> bool {
    match pin {
        Pin::Pinned(pin) => {
            if let Err(error) = send(pin, signal) {
                log_line!("holder_keeper_lost_signal_failed: {error}");
            }
            true
        }
        Pin::NoHandle(why) => {
            log_line!("holder_keeper_lost_by_pid: {why}");
            by_pid(signal);
            true
        }
        Pin::Refused(why) => {
            log_line!("holder_keeper_lost_no_pin: the host has no verified descriptor: {why}");
            false
        }
    }
}

/// Signal `host` through `pin` ([`signal_pinned`]): through its verified descriptor, or by
/// its re-checked pid on a system with none. Whether a signal could be sent.
#[cfg(target_os = "linux")]
fn signal_lost(pin: &HostPin, host: &ProcessIdentity, signal: i32) -> bool {
    signal_pinned(
        pin,
        signal,
        |pin, signal| pin.signal(signal),
        |signal| {
            let _ = signal_process(host, signal);
        },
    )
}

impl Holder {
    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Whether the recorded host runs now: a process with its recorded pid and start time.
    fn host_alive(&self) -> bool {
        self.writer.snapshot().host.is_some_and(|host| {
            matches!(read_identity(host.identity.pid), Ok(Some(current)) if current == host.identity)
        })
    }

    /// A fenced request at `generation` may act only for the instance attached at the
    /// highest generation any instance attached at.
    pub(super) fn fence(&self, generation: u64) -> Result<(), (&'static str, String)> {
        let highest = self.writer.snapshot().highest_generation;
        if generation < highest {
            return Err((
                code::STALE_GENERATION,
                format!("generation {generation} is below the attached generation {highest}"),
            ));
        }
        if generation > highest {
            return Err((
                code::NOT_ATTACHED,
                format!("no instance attached at generation {generation}"),
            ));
        }
        Ok(())
    }

    /// Stop the host for `reason`. The keeper's forced ladder sends SIGTERM, then SIGKILL
    /// 500 ms later and reaps. A launch with `term_grace` gets SIGTERM and an early-ending
    /// wait first; only a host still running at its deadline needs the forced ladder. A
    /// host that speaks line records has its stdin closed first, its own orderly shutdown,
    /// and the keeper's ladder follows only if it is still running [`super::rpc::STDIN_GRACE`]
    /// after the stop was taken. The grace bounds closing the stdin too: a write the host
    /// doesn't read holds the stdin, and at the grace's end the ladder runs anyway and the
    /// write is cut off.
    fn stop_host(self: &Arc<Self>, reason: ExitReason) {
        #[cfg(all(unix, feature = "test-support", debug_assertions))]
        super::grant_witness::revoke();
        {
            let mut state = self.state();
            if state.stopping.is_some() || state.ended {
                return;
            }
            state.stopping = Some(reason);
            state.stop_phase = Some(if self.rpc.is_some() { "stdin" } else { "term" });
        }
        if let Some(rpc) = self.rpc.clone() {
            let holder = self.clone();
            let deadline = tokio::time::Instant::now() + super::rpc::STDIN_GRACE;
            tokio::spawn(async move {
                let closed = tokio::time::timeout_at(deadline, rpc.close_stdin())
                    .await
                    .is_ok();
                while tokio::time::Instant::now() < deadline && !holder.state().ended {
                    tokio::time::sleep(WATCH_POLL).await;
                }
                if !holder.state().ended {
                    holder.state().stop_phase = Some("forced_ladder");
                    #[cfg(windows)]
                    rpc.cut_off();
                    holder.close_owner();
                }
                if !closed {
                    rpc.cut_off();
                }
            });
            return;
        }
        #[cfg(unix)]
        if let Some(grace) = self.term_grace {
            let deadline = tokio::time::Instant::now() + grace;
            let host = self.writer.snapshot().host.map(|host| host.identity);
            {
                let state = self.state();
                if state.ended {
                    return;
                }
                if let Some(host) = host {
                    // Send once, only before the keeper's EXIT has been read. Without a
                    // pidfd, reuse would require exit, keeper reap and pid reuse between
                    // the identity read and kill, while an EXIT at least 500 ms old has
                    // not been read here. Linux's verified pidfd closes that window.
                    self.signal_lost_host(&host, TERM);
                }
            }
            let holder = self.clone();
            tokio::spawn(async move {
                let ended = holder.host_end.notified();
                tokio::pin!(ended);
                ended.as_mut().enable();
                if !holder.state().ended {
                    let _ = tokio::time::timeout_at(deadline, ended).await;
                }
                let mut state = holder.state();
                if !state.ended {
                    state.stop_phase = Some("forced_ladder");
                    holder.close_owner();
                }
            });
            return;
        }
        self.state().stop_phase = Some("forced_ladder");
        self.close_owner();
    }

    /// Have the keeper run its ladder on the host now.
    fn close_owner(&self) {
        self.watch
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .close_owner();
    }

    /// One of the host's lines, cut to [`super::rpc::RECORD_KEEP`] input bytes before
    /// lossy UTF-8 conversion: an event, and a question the holder answers cancelled itself
    /// while no instance is attached to.
    fn host_line(self: &Arc<Self>, line: String) {
        let question = self.rpc.as_ref().and_then(|rpc| rpc.asked(&line));
        self.push_event(Some(line.into()));
        let detached = self.state().attached.is_none();
        if let (Some(id), Some(rpc)) = (question, self.rpc.clone()) {
            if detached {
                tokio::spawn(async move { rpc.cancel(id).await });
            } else {
                rpc.keep_open(&id);
            }
        }
    }

    /// A host event, or a break in the stream (`None`): keep it under the next position,
    /// dropping the oldest beyond [`EVENT_BUFFER`] records or [`EVENT_BUFFER_BYTES`] text
    /// bytes, always keeping the newest, and send it to a subscribed instance.
    fn push_event(&self, data: Option<Event>) {
        let mut state = self.state();
        let position = state.buffer_event(data.clone(), overrides::get());
        if let Some(attached) = state.attached.as_ref().filter(|a| a.subscribed) {
            attached.send_event(event_message(position, data));
        }
    }

    /// Start sending the attached instance on `connection` the host's events after `from`:
    /// first the buffered ones, then each new one. A position the buffer no longer holds,
    /// or none at all, starts with `catch_up`: the instance reads the host's state in full.
    fn subscribe(&self, connection: u64, from: Option<u64>) {
        let mut state = self.state();
        let messages = state.resume_events(from);
        let Some(attached) = state
            .attached
            .as_mut()
            .filter(|attached| attached.connection == connection)
        else {
            return;
        };
        for message in messages {
            attached.send_event(message);
        }
        attached.subscribed = true;
    }

    /// Hand a plugin request to the attached instance, tagged with its generation; `None`
    /// when no instance is attached, which the plugin is answered `503 recovering`.
    pub(super) fn forward_plugin(
        &self,
        method: String,
        path: String,
        headers: Vec<(String, String)>,
        body: &[u8],
        reservation: Arc<super::limits::Reservation>,
    ) -> Option<PluginWait<'_>> {
        use base64::Engine;
        let mut state = self.state();
        let attached = state.attached.as_ref()?;
        let generation = attached.generation;
        let sender = attached.sender.clone();
        state.next_plugin += 1;
        let id = state.next_plugin;
        let request = FromHolder::PluginRequest {
            id,
            generation,
            method,
            path,
            headers,
            body: base64::engine::general_purpose::STANDARD.encode(body),
            resent: false,
        };
        sender
            .send(Outgoing::Plugin(id, reservation.clone()))
            .ok()?;
        let (reply, answer) = tokio::sync::oneshot::channel();
        state.plugin_pending.insert(
            id,
            PendingPlugin {
                generation,
                request,
                reply,
                reservation,
            },
        );
        Some(PluginWait {
            holder: self,
            id,
            answer,
        })
    }

    /// The answer to plugin request `id` from `generation`: taken only when it is the
    /// generation the request was sent to and the one attached now. Any other answer comes
    /// from an instance a newer one displaced, and is dropped.
    fn plugin_response(
        &self,
        id: u64,
        generation: u64,
        status: u16,
        headers: Vec<(String, String)>,
        body: &str,
    ) -> bool {
        use base64::Engine;
        let current = self.writer.snapshot().highest_generation;
        let mut state = self.state();
        let current_request = state
            .plugin_pending
            .get(&id)
            .is_some_and(|pending| pending.generation == generation && generation == current);
        if !current_request {
            log_line!("holder_plugin_response_dropped: id={id} generation={generation}");
            return false;
        }
        let Some(pending) = state.plugin_pending.remove(&id) else {
            return false;
        };
        let body = base64::engine::general_purpose::STANDARD
            .decode(body)
            .unwrap_or_default();
        let _ = pending.reply.send(PluginAnswer {
            status,
            headers,
            body,
        });
        true
    }

    /// How the holder calls its host, for a host with a control listener.
    pub(super) fn control(&self) -> Option<&HostControl> {
        self.control.as_ref()
    }

    /// Write the host's inventory record, now that it announced `port` (or runs, for a host
    /// that announces none), unless the host already ended.
    fn write_inventory(&self, port: Option<u16>) {
        let Some(spec) = &self.inventory else {
            return;
        };
        let record = self.writer.snapshot();
        let (Some(host), Ok(Some(owner))) = (record.host, read_identity(std::process::id())) else {
            return;
        };
        let record = inventory_record(spec, &host.identity, &owner, port);
        let mut bytes = serde_json::to_vec(&record).unwrap_or_default();
        bytes.push(b'\n');
        // Under the state's lock, so a host that ends meanwhile has its record removed
        // after this write, never before it.
        let state = self.state();
        if state.ended {
            return;
        }
        if let Err(error) = record::write_private_atomically(&spec.path, &bytes) {
            log_line!("holder_inventory_write_failed: {error}");
        }
        drop(state);
    }

    /// Remove the host's inventory record: call only once the host is proven gone.
    fn remove_inventory(&self) {
        if let Some(spec) = &self.inventory {
            match std::fs::remove_file(&spec.path) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => log_line!("holder_inventory_remove_failed: {error}"),
            }
        }
    }

    /// Take op `op_id` for a mutation ([`OpTable::admit`]): `Ok(true)` when it is new and
    /// the caller must send it, `Ok(false)` when it was taken before and is answered from
    /// its record.
    pub(super) fn admit_op(
        &self,
        op_id: &str,
        fingerprint: String,
        conflict: Option<String>,
        once: bool,
        subject: Option<String>,
    ) -> Result<bool, OpRefusal> {
        self.ops().admit(NewOp {
            op_id: op_id.to_owned(),
            fingerprint,
            conflict,
            once,
            subject,
        })
    }

    fn ops(&self) -> std::sync::MutexGuard<'_, OpTable> {
        self.ops.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// A mutation as op `op_id`: a new one is sent to the host once, unless an earlier op
    /// with the same conflict key is `unknown`; a known one is answered from its record,
    /// never sent again. Answers once the op is `done` or `unknown`.
    async fn mutate(
        self: &Arc<Self>,
        op_id: String,
        fingerprint: String,
        conflict: Option<String>,
        (once, subject): (bool, Option<String>),
        (method, path, body): (String, String, Option<serde_json::Value>),
    ) -> Result<OpRecord, (&'static str, String)> {
        let Some(rpc) = self.rpc.clone() else {
            // A host with a control listener is called through the host-call listener,
            // which keeps the same op records ([`super::proxy`]).
            return Err((
                code::HOST_UNREACHABLE,
                "this host's calls go through its host-call listener".into(),
            ));
        };
        let line = match (method.as_str(), path.as_str(), body) {
            ("LINE", "", Some(body)) => body.to_string(),
            _ => {
                return Err((
                    code::BAD_REQUEST,
                    "a mutation of this host is one line: method LINE, no path, a body".into(),
                ))
            }
        };
        if self
            .admit_op(&op_id, fingerprint, conflict, once, subject)
            .map_err(|refusal| (refusal.code, refusal.message))?
        {
            // Its own task: a handover never cancels a mutation in flight. Its outcome
            // comes back from the task, since a `once` op's record is gone once it is done.
            let holder = self.clone();
            let op = op_id.clone();
            let sent = tokio::spawn(async move { holder.send_line(&rpc, op, line).await });
            if let Ok(Some(answer)) = sent.await {
                return Ok(answer);
            }
        }
        self.settled(&op_id).await.ok_or_else(|| gone(&op_id))
    }

    /// Write op `op_id`'s line to the host's stdin: `done` once written whole, `done` with
    /// `not_sent` when none of it was, `unknown` when only part of it may have been. The
    /// op's record as it ended.
    async fn send_line(&self, rpc: &Rpc, op_id: String, line: String) -> Option<OpRecord> {
        self.set_op(&op_id, OpState::Pending, None);
        match rpc.write_line(&line).await {
            Written::Done => self.set_op(
                &op_id,
                OpState::Done,
                Some(serde_json::json!({"written": true})),
            ),
            // It never reached the host, so it did nothing: a definite failure.
            Written::NotSent(why) => self.set_op(
                &op_id,
                OpState::Done,
                Some(serde_json::json!({"error": code::NOT_SENT, "message": why, "not_forwarded": true})),
            ),
            Written::Lost(why) => self.set_op(
                &op_id,
                OpState::Unknown,
                Some(serde_json::json!({"error": "lost", "message": why})),
            ),
        }
    }

    /// Op `op_id` moves to `state` ([`OpTable::set`]): the record as it now stands, which
    /// for a `once` op that is done is the only copy left.
    pub(super) fn set_op(
        &self,
        op_id: &str,
        state: OpState,
        result: Option<serde_json::Value>,
    ) -> Option<OpRecord> {
        let answer = self.ops().set(op_id, state, result);
        self.ops_changed.notify_waiters();
        answer
    }

    /// Op `op_id` once it is `done` or `unknown`; `None` when the holder holds no record of
    /// it, or drops it meanwhile (a `once` op once it is done).
    pub(super) async fn settled(&self, op_id: &str) -> Option<OpRecord> {
        loop {
            let changed = self.ops_changed.notified();
            match self.ops().get(op_id) {
                None => return None,
                Some(op) if matches!(op.state, OpState::Done | OpState::Unknown) => {
                    return Some(op.clone())
                }
                Some(_) => {}
            }
            changed.await;
        }
    }

    /// The ops not yet done, which pass to a newly attached instance.
    fn open_ops(&self) -> Vec<OpRecord> {
        self.ops().open()
    }

    /// The instance confirmed what `unknown` op `op_id` did, from the host's own record:
    /// it is done with `outcome`, and work behind it may run.
    fn resolve(
        &self,
        op_id: &str,
        outcome: serde_json::Value,
    ) -> Result<OpRecord, (&'static str, String)> {
        let answer = self.ops().resolve(op_id, outcome);
        self.ops_changed.notify_waiters();
        answer
    }

    /// The keeper died on its own, so nothing parents the host any more and nothing would
    /// stop it. The holder stops the host with the keeper's own sequence (SIGTERM, then
    /// SIGKILL after the keeper's grace), waits until the host is proven gone (whatever now
    /// parents it reaps it), and then reports `keeper_lost`. No new keeper is started:
    /// nothing could become the host's parent again.
    ///
    /// No parent holds the host unreaped now, so its pid alone could name another process
    /// by the time a signal arrives: it can end, be reaped and its pid be reused between an
    /// identity check and the signal. On Linux the holder signals through the pidfd it
    /// opened and verified when it recorded the host ([`HostPin`]). On a Linux system with
    /// no pidfds, as on macOS, it signals the pid after re-checking its identity. With a
    /// handle that didn't verify it sends nothing, and the host is left to the holder's
    /// exit and the daemon's containment (the process group it ends with its terminal kill).
    #[cfg(unix)]
    async fn keeper_lost(&self) {
        log_line!("holder_keeper_lost: the keeper exited before its host");
        {
            let mut state = self.state();
            state.stopping = Some(ExitReason::KeeperLost);
            state.stop_phase = Some("keeper_lost_ladder");
        }
        if let Some(host) = self.writer.snapshot().host.map(|host| host.identity) {
            if self.signal_lost_host(&host, TERM) {
                tokio::time::sleep(thalamus_host_supervisor::KEEPER_GRACE).await;
                if !proven_gone(&host) {
                    self.signal_lost_host(&host, KILL);
                }
                while !proven_gone(&host) {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            } else {
                log_line!(
                    "holder_keeper_lost_unsignalled: host {} is {}",
                    host.pid,
                    if proven_gone(&host) {
                        "gone"
                    } else {
                        "not proven gone"
                    }
                );
            }
        }
        self.host_ended(ExitReason::KeeperLost, None);
    }

    #[cfg(windows)]
    async fn keeper_lost(&self) {
        log_line!("holder_keeper_lost: the keeper exited before reporting its host");
        if let Some(rpc) = &self.rpc {
            rpc.cut_off();
        }
        let host = self.writer.snapshot().host.map(|host| host.identity);
        if let Some(host) = host {
            // The keeper's job closes with it. Wait for the host's process handle to
            // signal; a stale PID or a record left across a restart is not stop authority.
            let deadline = Instant::now() + thalamus_host_supervisor::REAP_MARGIN;
            while !proven_gone(&host) {
                if Instant::now() >= deadline {
                    log_line!("holder_keeper_lost: host {} is not proven gone", host.pid);
                    self.state().stopping = Some(ExitReason::KeeperLost);
                    self.done.notify_one();
                    return;
                }
                tokio::time::sleep(WATCH_POLL).await;
            }
        }
        self.host_ended(ExitReason::KeeperLost, None);
    }

    /// Signal the host for a polite stop or after keeper loss: whether it can be signalled.
    #[cfg(target_os = "linux")]
    fn signal_lost_host(&self, host: &ProcessIdentity, signal: i32) -> bool {
        signal_lost(&self.host_pin, host, signal)
    }

    /// Signal the host for a polite stop or after keeper loss: whether it can be signalled.
    ///
    /// macOS has no handle for a process that isn't the caller's child, so the holder
    /// signals by pid after re-checking the host's identity. The gap is one identity read to
    /// one `kill`. A polite stop checks the holder's end state first; after keeper loss,
    /// asking the daemon to kill the whole containment instead would end every other host.
    #[cfg(target_os = "macos")]
    fn signal_lost_host(&self, host: &ProcessIdentity, signal: i32) -> bool {
        let _ = signal_process(host, signal);
        true
    }

    /// The host has ended for `reason`: record it, then deliver the notice to the attached
    /// instance, or keep it for the next one.
    fn host_ended(&self, reason: ExitReason, status: Option<i32>) {
        #[cfg(all(unix, feature = "test-support", debug_assertions))]
        super::grant_witness::revoke();
        let notice = ExitNotice { reason, status };
        if let Err(error) = self.writer.update(|record| {
            record.stopped = true;
            record.exit_reason = Some(reason);
            record.exit_status = status;
        }) {
            log_line!("holder_record_write_failed: {error}");
        }
        let mut state = self.state();
        state.ended = true;
        state.ended_at = Some(Instant::now());
        log_line!(
            "holder_host_ended: phase={} status={status:?}",
            state.stop_phase.unwrap_or("unexpected")
        );
        self.host_end.notify_waiters();
        // The keeper reported terminal status, or the holder saw the host proven gone:
        // its inventory names no running host. Removed under the state's lock, so a late
        // announcement can't write it again.
        self.remove_inventory();
        // The attached instance's connection writes the notice and then lets the holder
        // exit. Kept in the state whether or not it is handed on, so a connection that
        // closes before writing it, or no connection at all, leaves it for the next `hello`.
        state.exit = Some(notice.clone());
        if let Some(attached) = &state.attached {
            let _ = attached.sender.send(FromHolder::Exit(notice).into());
        }
    }

    /// Wait until every copy of the host's output has finished, at most until
    /// [`OUTPUT_BOUND`] after the host's end became known. A copy still running then is
    /// logged by its stream: the rest of that stream is lost when the holder exits.
    async fn output_copied(&self) {
        let deadline = self.state().ended_at.unwrap_or_else(Instant::now) + OUTPUT_BOUND;
        loop {
            let running: Vec<&'static str> = self
                .followers
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .iter()
                .filter(|(_, follower)| !follower.is_finished())
                .map(|(stream, _)| *stream)
                .collect();
            if running.is_empty() {
                return;
            }
            if Instant::now() >= deadline {
                for stream in running {
                    log_line!(
                        "holder_host_output_cut_short: the host's {stream} was still being copied {OUTPUT_BOUND:?} after the host's end; the rest of it is not kept"
                    );
                }
                return;
            }
            tokio::time::sleep(OUTPUT_POLL).await;
        }
    }
}

// Every argument is one of the holder's parts, each made on the main thread before the
// runtime starts.
async fn serve(
    spec: HolderSpec,
    writer: RecordWriter,
    secret: String,
    listener: std::net::TcpListener,
    mut launched: LaunchedHost,
    plugin: Option<(std::net::TcpListener, String)>,
    proxy: Option<std::net::TcpListener>,
) -> io::Result<i32> {
    // Everything here that can fail runs before the holder watches its keeper, so a failure
    // first makes sure the host isn't left running with nothing to stop it.
    type Prepared = (
        Option<Arc<Rpc>>,
        Option<std::process::ChildStdout>,
        tokio::net::TcpListener,
        Option<(tokio::net::TcpListener, Arc<super::proxy::Proxy>)>,
        Option<(tokio::net::TcpListener, String)>,
    );
    let prepared = (|| -> io::Result<Prepared> {
        let (rpc, stdout) = match launched.rpc.take() {
            Some((stdin, stdout)) => (Some(Arc::new(Rpc::new(stdin)?)), Some(stdout)),
            None => (None, None),
        };
        listener.set_nonblocking(true)?;
        let listener = tokio::net::TcpListener::from_std(listener)?;
        let proxy = match proxy {
            Some(proxy) => {
                proxy.set_nonblocking(true)?;
                let endpoint = format!("http://{}", proxy.local_addr()?);
                Some((
                    tokio::net::TcpListener::from_std(proxy)?,
                    Arc::new(super::proxy::Proxy::new(endpoint)),
                ))
            }
            None => None,
        };
        let plugin = match plugin {
            Some((listener, token)) => {
                listener.set_nonblocking(true)?;
                Some((tokio::net::TcpListener::from_std(listener)?, token))
            }
            None => None,
        };
        Ok((rpc, stdout, listener, proxy, plugin))
    })();
    let (rpc, stdout, listener, proxy, plugin) = match prepared {
        Ok(prepared) => prepared,
        Err(error) => {
            launched.stop_if_keeper_lost(&writer, &error);
            return Err(error);
        }
    };
    #[cfg(target_os = "linux")]
    let host_pin = launched.host_pin;
    let LaunchedHost {
        watch,
        control,
        followers,
        ..
    } = launched;
    let holder = Arc::new(Holder {
        #[cfg(unix)]
        term_grace: spec.term_grace,
        host_end: tokio::sync::Notify::new(),
        proxy: proxy.as_ref().map(|(_, proxy)| proxy.clone()),
        inventory: spec.inventory.clone(),
        host_id: spec.host_id.clone(),
        secret,
        writer,
        watch: Mutex::new(watch),
        state: Mutex::new(State {
            detached_since: Some(Instant::now()),
            next_position: 1,
            ..State::default()
        }),
        done: tokio::sync::Notify::new(),
        control,
        rpc,
        followers: Mutex::new(followers),
        #[cfg(target_os = "linux")]
        host_pin,
        ops: Mutex::new(OpTable::default()),
        ops_changed: tokio::sync::Notify::new(),
    });
    if let Some((listener, token)) = plugin {
        let list = spec.plugin_link.as_ref();
        let list = list.and_then(|link| link.model_list.clone());
        tokio::spawn(super::plugin::serve(listener, token, holder.clone(), list));
    }
    if let Some((listener, proxy)) = proxy {
        tokio::spawn(super::proxy::serve(listener, holder.clone(), proxy));
    }
    if let (Some(_), Some(control)) = (&holder.inventory, holder.control.clone()) {
        let holder = holder.clone();
        tokio::spawn(async move {
            if let Some(port) = control.announced_port().await {
                holder.write_inventory(Some(port));
            }
        });
    }
    if let Some(stdout) = stdout {
        // A host that speaks line records announces nothing: it runs once recorded.
        holder.write_inventory(None);
        let copy = {
            let holder = holder.clone();
            tokio::spawn(async move {
                super::rpc::follow(stdout, |line| holder.host_line(line)).await;
            })
        };
        holder
            .followers
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .push(("stdout", Follower::Task(copy)));
    }
    if let Some(path) = spec.control.as_ref().and_then(|c| c.events_path.clone()) {
        let holder = holder.clone();
        tokio::spawn(async move {
            if let Some(control) = &holder.control {
                control
                    .follow_events(&path, |event| holder.push_event(forwardable(event)))
                    .await;
            }
        });
    }
    let mut watcher = tokio::spawn(watch_host(holder.clone()));
    let accepter = {
        let holder = holder.clone();
        tokio::spawn(async move {
            let connections = Arc::new(tokio::sync::Semaphore::new(CONTROL_CONNECTIONS));
            let unproven = Arc::new(tokio::sync::Semaphore::new(UNPROVEN_CONNECTIONS));
            while let Ok((stream, _)) = listener.accept().await {
                let permits = connections
                    .clone()
                    .try_acquire_owned()
                    .and_then(|connection| {
                        unproven
                            .clone()
                            .try_acquire_owned()
                            .map(|proof| (connection, proof))
                    });
                match permits {
                    Ok((connection_permit, proof)) => {
                        let holder = holder.clone();
                        tokio::spawn(async move {
                            let _connection = connection_permit;
                            connection(holder, stream, proof).await;
                        });
                    }
                    Err(_) => {
                        // No task or queue entry for an excess connection. One nonblocking
                        // write is enough to tell a peer why its connection is closing.
                        super::limits::refuse_connection(stream, CONTROL_BUSY);
                    }
                }
            }
        })
    };
    tokio::select! {
        () = holder.done.notified() => {}
        watched = &mut watcher => {
            if let Err(error) = watched {
                // Nothing else notices the host's end or the keeper's loss, or keeps the
                // orphan bound. Leave at once, so the keeper sees its holder gone and stops
                // the host with its ladder, rather than live on with a host nobody watches.
                log_line!("holder_watcher_ended: {error}");
                std::process::exit(WATCHER_LOST_EXIT);
            }
            // The watcher returns only once it has let the holder go.
            holder.done.notified().await;
        }
    }
    // Give the delivered notice a moment to leave, then wait for the keeper to finish its
    // ladder and exit, so the holder never leaves before its keeper; and, alongside, for
    // the copies of the host's output to finish, so what the host wrote last isn't lost.
    tokio::time::sleep(Duration::from_millis(100)).await;
    accepter.abort();
    watcher.abort();
    let keeper_gone = async {
        let deadline = tokio::time::Instant::now()
            + thalamus_host_supervisor::KEEPER_GRACE
            + thalamus_host_supervisor::REAP_MARGIN;
        while tokio::time::Instant::now() < deadline {
            let exited = holder
                .watch
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .supervisor_exit();
            if !matches!(exited, Ok(None)) {
                break;
            }
            tokio::time::sleep(WATCH_POLL).await;
        }
    };
    tokio::join!(keeper_gone, holder.output_copied());
    Ok(0)
}

/// Follow the host through its keeper, which reports the host's exit with its status, and
/// the keeper itself: a keeper that exits before reporting its host's exit has lost the
/// host. Also keep the orphan bound.
async fn watch_host(holder: Arc<Holder>) {
    let mut host_done = false;
    loop {
        tokio::time::sleep(WATCH_POLL).await;
        if overrides::get().watcher_panics {
            panic!("the test override makes the holder's watcher panic");
        }
        if !host_done {
            let (exit, keeper_exit) = {
                let mut watch = holder.watch.lock().unwrap_or_else(|p| p.into_inner());
                let exit = watch.peek_exit();
                // Read the keeper's own exit after its report, so a report it sent just
                // before exiting is never missed.
                (exit, watch.supervisor_exit())
            };
            let exit = match exit {
                Ok(exit) => exit,
                Err(error) => {
                    log_line!("holder_keeper_notice_failed: {error}");
                    None
                }
            };
            if let Some(status) = exit {
                #[cfg(unix)]
                use std::os::unix::process::ExitStatusExt;
                let reason = holder.state().stopping.unwrap_or(ExitReason::HostExited);
                #[cfg(unix)]
                let raw = Some(status.into_raw());
                #[cfg(windows)]
                let raw = status.code();
                holder.host_ended(reason, raw);
                host_done = true;
                if reason == ExitReason::OrphanStop {
                    // Stopped at the orphan bound: leave now, the reason in the record.
                    holder.done.notify_one();
                    return;
                }
                continue;
            }
            if matches!(keeper_exit, Ok(Some(_))) {
                holder.keeper_lost().await;
                host_done = true;
                continue;
            }
        }
        let detached = holder.state().detached_since;
        if detached.is_some_and(|since| since.elapsed() >= orphan_bound()) {
            if host_done {
                // The host ended while no instance was attached, and none came: leave with
                // the reason already recorded.
                holder.done.notify_one();
                return;
            }
            log_line!("holder_orphan_stop: no module instance attached within the orphan bound");
            holder.stop_host(ExitReason::OrphanStop);
        }
    }
}

/// Write `message` and then close: a refusal or a one-shot answer.
async fn answer_and_close(writer: &mut tokio::net::tcp::OwnedWriteHalf, message: FromHolder) {
    let _ = protocol::send(writer, &message).await;
}

fn refused(code: &str, message: impl Into<String>) -> FromHolder {
    FromHolder::Refused {
        code: code.into(),
        message: message.into(),
        id: None,
    }
}

/// A refusal of the request `id`.
fn refused_id(code: &str, message: impl Into<String>, id: u64) -> FromHolder {
    FromHolder::Refused {
        code: code.into(),
        message: message.into(),
        id: Some(id),
    }
}

/// An event, or a break in the stream, as the instance receives it.
fn event_message(position: u64, data: Option<Event>) -> FromHolder {
    match data {
        Some(Event::Data(data)) => FromHolder::Event { position, data },
        Some(Event::SessionCatchUp(session_id)) => FromHolder::CatchUp {
            next: position + 1,
            reason: "gap".into(),
            session_id: Some(session_id),
        },
        None => FromHolder::CatchUp {
            next: position + 1,
            reason: "gap".into(),
            session_id: None,
        },
    }
}

#[cfg(any(test, feature = "test-support"))]
pub fn forwarded_event_for_test(data: String) -> String {
    let mut state = State {
        next_position: 1,
        ..State::default()
    };
    state.buffer_event(forwardable(Some(data)), &overrides::Override::default());
    serde_json::to_string(&state.resume_events(Some(0))[0]).unwrap()
}

/// The refusal for an op the holder holds no record of any more: a `once` op that is done,
/// whose answer went to the caller that sent it.
fn gone(op_id: &str) -> (&'static str, String) {
    (
        code::NO_SUCH_OP,
        format!("op {op_id} was sent once and is done; its record is gone"),
    )
}

fn op_reply(id: u64, answer: Result<OpRecord, (&'static str, String)>) -> FromHolder {
    match answer {
        Ok(op) => FromHolder::Reply {
            id,
            result: serde_json::to_value(op).unwrap_or_default(),
        },
        Err((code, message)) => refused_id(code, message, id),
    }
}

/// How long a control connection may take to send its first message, and how large that
/// message may be: until it proves it holds the secret, the holder neither waits nor
/// buffers more for it.
const FIRST_MESSAGE_WITHIN: Duration = Duration::from_secs(5);
const FIRST_MESSAGE_BYTES: usize = 4 << 10;
/// Include connections holding grants and the active attachment in the total cap.
const CONTROL_CONNECTIONS: usize = 64;
/// At most 16 peers may wait to prove themselves. Reject new peers, never displace one
/// that already has a challenge and may be about to answer it.
const UNPROVEN_CONNECTIONS: usize = 16;
const CONTROL_BUSY: &[u8] = b"{\"type\":\"refused\",\"code\":\"connection_limit\",\"message\":\"the holder's control listener has no free connection slot\"}\n";

async fn first_message(
    reader: &mut BufReader<tokio::net::tcp::OwnedReadHalf>,
    write: &mut tokio::net::tcp::OwnedWriteHalf,
    field: &str,
) -> Option<ToHolder> {
    let message = tokio::time::timeout(
        FIRST_MESSAGE_WITHIN,
        protocol::receive_limited(reader, FIRST_MESSAGE_BYTES),
    )
    .await;
    let why = match message {
        Ok(Ok(message)) => return message,
        Ok(Err(error)) => format!("{field}: {error}"),
        Err(_) => format!("{field} did not arrive in time"),
    };
    answer_and_close(write, refused(code::BAD_REQUEST, why)).await;
    None
}

async fn authenticate(
    secret: &str,
    reader: &mut BufReader<tokio::net::tcp::OwnedReadHalf>,
    write: &mut tokio::net::tcp::OwnedWriteHalf,
) -> bool {
    let holder_nonce = super::secret::random_hex(16);
    let challenge = FromHolder::Challenge {
        nonce: holder_nonce.clone(),
        protocols: vec![protocol::HOLDER_PROTOCOL.into()],
    };
    if protocol::send(write, &challenge).await.is_err() {
        return false;
    }
    let Some(message) = first_message(reader, write, "authenticate").await else {
        return false;
    };
    let refusal = match message {
        ToHolder::Authenticate {
            protocol,
            nonce,
            proof,
        } => {
            if protocol != super::protocol::HOLDER_PROTOCOL {
                refused(
                    code::PROTOCOL_UNSUPPORTED,
                    format!(
                        "authenticate.protocol must be {}",
                        super::protocol::HOLDER_PROTOCOL
                    ),
                )
            } else if !super::secret::valid_nonce(&nonce) {
                refused(code::BAD_REQUEST, "authenticate.nonce is not 32 hex digits")
            } else if !super::secret::same_secret(
                &super::secret::module_proof(secret, &holder_nonce, &nonce),
                &proof,
            ) {
                refused(code::BAD_PROOF, "authenticate.proof does not match")
            } else {
                return protocol::send(
                    write,
                    &FromHolder::Authenticated {
                        proof: super::secret::holder_proof(secret, &holder_nonce, &nonce),
                    },
                )
                .await
                .is_ok();
            }
        }
        _ => refused(code::BAD_PROOF, "the first message must be authenticate"),
    };
    answer_and_close(write, refusal).await;
    false
}

async fn connection(
    holder: Arc<Holder>,
    stream: tokio::net::TcpStream,
    unproven: tokio::sync::OwnedSemaphorePermit,
) {
    protocol::send_lines_at_once(&stream);
    let (read, mut write) = stream.into_split();
    let mut reader = BufReader::new(read);
    if !authenticate(&holder.secret, &mut reader, &mut write).await {
        return;
    }
    drop(unproven);
    let Some(first) = first_message(&mut reader, &mut write, "request").await else {
        return;
    };
    let chosen = protocol::HOLDER_PROTOCOL.to_owned();
    match first {
        ToHolder::Describe { .. } => {
            let (op_records, kept_ops) = {
                let ops = holder.ops();
                (ops.len() as u64, ops.kept() as u64)
            };
            let message = FromHolder::Described {
                protocol: chosen,
                record: Box::new(holder.writer.snapshot()),
                host_alive: holder.host_alive(),
                exit: holder.state().exit.clone(),
                op_records,
                kept_ops,
            };
            answer_and_close(&mut write, message).await;
        }
        ToHolder::Stop {
            id,
            reason,
            generation,
            ..
        } => {
            let answer = stop(&holder, id, &reason, generation);
            answer_and_close(&mut write, answer).await;
        }
        ToHolder::Hello {
            instance,
            generation,
            confirm,
            ..
        } => {
            if confirm {
                // The instance checks the record before this holder changes anything; it
                // closes the connection when it can't serve the host.
                let offered = FromHolder::Offered {
                    protocol: chosen.clone(),
                    record: Box::new(offered_record(&holder)),
                };
                if let Err(error) = protocol::send(&mut write, &offered).await {
                    log_attachment_close(
                        &holder.host_id,
                        generation,
                        None,
                        AttachmentEnd::Write("offered", error),
                    );
                    return;
                }
                let end = match first_message(&mut reader, &mut write, "confirm").await {
                    Some(ToHolder::Confirm) => None,
                    Some(_) => Some(AttachmentEnd::Reason("expected_confirm")),
                    None => Some(AttachmentEnd::Reason("no_confirm")),
                };
                if let Some(end) = end {
                    log_attachment_close(&holder.host_id, generation, None, end);
                    return;
                }
            }
            attach(holder, chosen, instance, generation, reader, write).await
        }
        ToHolder::ReadGrant { .. } => {
            let Some(proxy) = holder.proxy.clone() else {
                answer_and_close(
                    &mut write,
                    refused(code::HOST_UNREACHABLE, "this host takes no calls"),
                )
                .await;
                return;
            };
            let (id, grant) = proxy.grant_reader();
            let granted = FromHolder::Granted {
                protocol: chosen,
                grant,
            };
            if protocol::send(&mut write, &granted).await.is_ok() {
                // The grant lasts while the reader keeps this connection open.
                let _ = tokio::io::AsyncReadExt::read(&mut reader, &mut [0; 1]).await;
            }
            proxy.revoke_reader(id);
        }
        ToHolder::Mutate {
            id,
            generation,
            op_id,
            fingerprint,
            conflict,
            method,
            path,
            body,
            once,
            subject,
            ..
        } => {
            let answer = match holder.fence(generation) {
                Err((code, message)) => refused_id(code, message, id),
                Ok(()) => op_reply(
                    id,
                    holder
                        .mutate(
                            op_id,
                            fingerprint,
                            conflict,
                            (once, subject),
                            (method, path, body),
                        )
                        .await,
                ),
            };
            answer_and_close(&mut write, answer).await;
        }
        ToHolder::PluginResponse {
            id,
            generation,
            status,
            headers,
            body,
            ..
        } => {
            let answer = match holder.fence(generation) {
                Err((code, message)) => refused_id(code, message, id),
                Ok(()) => FromHolder::Reply {
                    id,
                    result: serde_json::json!({
                        "taken": holder.plugin_response(id, generation, status, headers, &body)
                    }),
                },
            };
            answer_and_close(&mut write, answer).await;
        }
        #[cfg(feature = "test-support")]
        ToHolder::CloseStdinForTest { .. } | ToHolder::ReadGrantForTest { .. } => {
            answer_and_close(
                &mut write,
                refused(code::BAD_REQUEST, "this request needs an attachment"),
            )
            .await;
        }
        ToHolder::Authenticate { .. }
        | ToHolder::Subscribe { .. }
        | ToHolder::Op { .. }
        | ToHolder::Resolve { .. }
        | ToHolder::Confirm => {
            answer_and_close(
                &mut write,
                refused(code::BAD_REQUEST, "this request needs an attachment"),
            )
            .await;
        }
        #[cfg(all(feature = "test-support", debug_assertions))]
        ToHolder::RefusePromptsForTest { .. } => {
            answer_and_close(
                &mut write,
                refused(code::BAD_REQUEST, "this request needs an attachment"),
            )
            .await;
        }
    }
}

/// The record a `hello` is offered: the record as written, with any plugin protocols the
/// test-only override says a plugin negotiated after the last `describe`.
fn offered_record(holder: &Holder) -> HolderRecord {
    let mut record = holder.writer.snapshot();
    if let Some(late) = &overrides::get().hello_plugin_protocols {
        record.plugin.protocols_in_use.extend(late.iter().cloned());
    }
    record
}

/// A request on the attachment `connection`: answered at once, or by a task that sends its
/// answer through `replies`.
fn on_attachment(
    holder: &Arc<Holder>,
    connection: u64,
    request: ToHolder,
    replies: &mpsc::UnboundedSender<Outgoing>,
) -> Option<FromHolder> {
    match request {
        #[cfg(feature = "test-support")]
        ToHolder::ReadGrantForTest { id, generation } => {
            if let Err((code, message)) = holder.fence(generation) {
                return Some(refused_id(code, message, id));
            }
            match &holder.proxy {
                Some(proxy) => Some(FromHolder::Reply {
                    id,
                    result: serde_json::to_value(proxy.grant_reader_for_test())
                        .expect("a read grant serializes"),
                }),
                None => Some(refused_id(
                    code::BAD_REQUEST,
                    "the host has no read listener",
                    id,
                )),
            }
        }
        #[cfg(feature = "test-support")]
        ToHolder::CloseStdinForTest { id, generation } => {
            if let Err((code, message)) = holder.fence(generation) {
                return Some(refused_id(code, message, id));
            }
            let (holder, replies) = (holder.clone(), replies.clone());
            tokio::spawn(async move {
                if let Some(rpc) = &holder.rpc {
                    rpc.close_stdin().await;
                }
                let _ = replies.send(
                    FromHolder::Reply {
                        id,
                        result: serde_json::json!({"closed": true}),
                    }
                    .into(),
                );
            });
            None
        }
        ToHolder::Stop {
            id,
            reason,
            generation,
            ..
        } => Some(stop(holder, id, &reason, generation)),
        ToHolder::Authenticate { .. }
        | ToHolder::Describe { .. }
        | ToHolder::Hello { .. }
        | ToHolder::ReadGrant { .. }
        | ToHolder::Confirm => Some(refused(
            code::BAD_REQUEST,
            "describe, hello and read_grant open a connection of their own",
        )),
        ToHolder::Subscribe { from } => {
            holder.subscribe(connection, from);
            None
        }
        ToHolder::Mutate {
            id,
            generation,
            op_id,
            fingerprint,
            conflict,
            method,
            path,
            body,
            once,
            subject,
            ..
        } => {
            if let Err((code, message)) = holder.fence(generation) {
                return Some(refused_id(code, message, id));
            }
            let (holder, replies) = (holder.clone(), replies.clone());
            tokio::spawn(async move {
                let answer = holder
                    .mutate(
                        op_id,
                        fingerprint,
                        conflict,
                        (once, subject),
                        (method, path, body),
                    )
                    .await;
                let _ = replies.send(op_reply(id, answer).into());
            });
            None
        }
        ToHolder::Op { id, op_id } => {
            if holder.ops().get(&op_id).is_none() {
                return Some(refused_id(code::NO_SUCH_OP, format!("no op {op_id}"), id));
            }
            let (holder, replies) = (holder.clone(), replies.clone());
            tokio::spawn(async move {
                let answer = holder.settled(&op_id).await.ok_or_else(|| gone(&op_id));
                let _ = replies.send(op_reply(id, answer).into());
            });
            None
        }
        ToHolder::Resolve {
            id,
            generation,
            op_id,
            outcome,
        } => Some(op_reply(
            id,
            holder
                .fence(generation)
                .and_then(|()| holder.resolve(&op_id, outcome)),
        )),
        #[cfg(all(feature = "test-support", debug_assertions))]
        ToHolder::RefusePromptsForTest { id, generation } => {
            if let Err((code, message)) = holder.fence(generation) {
                Some(refused_id(code, message, id))
            } else if let Some(control) = &holder.control {
                control.refuse_prompts_for_test();
                Some(FromHolder::Reply {
                    id,
                    result: serde_json::json!({"refusing_prompts":true}),
                })
            } else {
                Some(refused_id(
                    code::BAD_REQUEST,
                    "the host has no control listener",
                    id,
                ))
            }
        }
        ToHolder::PluginResponse {
            id,
            generation,
            status,
            headers,
            body,
            ..
        } => {
            holder.plugin_response(id, generation, status, headers, &body);
            None
        }
    }
}

/// A fenced stop: refused below or above the attached generation, otherwise the host is
/// stopped with the keeper's ladder.
fn stop(holder: &Arc<Holder>, id: Option<u64>, reason: &str, generation: u64) -> FromHolder {
    if let Err((code, message)) = holder.fence(generation) {
        return refused(code, message);
    }
    log_line!("holder_stop: reason={reason} generation={generation}");
    #[cfg(all(unix, feature = "test-support", debug_assertions))]
    super::request_recorder::lifecycle(
        "CONTROL_STOP",
        generation,
        holder
            .writer
            .snapshot()
            .host
            .as_ref()
            .map(|host| &host.identity),
    );
    holder.stop_host(ExitReason::Stopped);
    FromHolder::Reply {
        id: id.unwrap_or(0),
        result: serde_json::json!({"stopping": true}),
    }
}

enum AttachmentEnd {
    Reason(&'static str),
    Replaced(u64),
    Read(&'static str, io::Error),
    Write(&'static str, io::Error),
}

impl std::fmt::Display for AttachmentEnd {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Reason(reason) => f.write_str(reason),
            Self::Replaced(generation) => write!(f, "revoked replacement_generation={generation}"),
            Self::Read(stage, error) => {
                // Serde's error text can quote the message; keep only its classification.
                if let Some(cause) = error.get_ref() {
                    if cause.is::<protocol::ControlLineTooLong>() {
                        return write!(f, "line_too_long stage={stage}");
                    }
                    if let Some(json) = cause.downcast_ref::<serde_json::Error>() {
                        return write!(
                            f,
                            "invalid_control_message stage={stage} category={:?} line={} column={}",
                            json.classify(),
                            json.line(),
                            json.column()
                        );
                    }
                }
                write!(
                    f,
                    "read_failed stage={stage} kind={:?} errno={:?}",
                    error.kind(),
                    error.raw_os_error()
                )
            }
            Self::Write(stage, error) => write!(
                f,
                "write_failed stage={stage} kind={:?} errno={:?}",
                error.kind(),
                error.raw_os_error()
            ),
        }
    }
}

fn log_attachment_close(
    host_id: &str,
    generation: u64,
    connection: Option<u64>,
    end: AttachmentEnd,
) {
    log_line!("holder_attachment_closed: host={host_id} generation={generation} connection={connection:?} reason={end}");
}

struct AttachmentLog<'a> {
    host_id: &'a str,
    generation: u64,
    connection: u64,
    end: Option<AttachmentEnd>,
}

impl Drop for AttachmentLog<'_> {
    fn drop(&mut self) {
        // Runtime shutdown drops attachment tasks after the host has ended.
        let end = self.end.take().unwrap_or_else(|| {
            AttachmentEnd::Reason(if std::thread::panicking() {
                "attachment_task_panicked"
            } else {
                "holder_shutdown"
            })
        });
        log_attachment_close(self.host_id, self.generation, Some(self.connection), end);
    }
}

async fn attach(
    holder: Arc<Holder>,
    chosen: String,
    instance: String,
    generation: u64,
    mut reader: BufReader<tokio::net::tcp::OwnedReadHalf>,
    mut write: tokio::net::tcp::OwnedWriteHalf,
) {
    let (sender, mut outbox) = mpsc::unbounded_channel();
    let (event_sender, mut event_outbox) = super::events::channel();
    let (connection, welcome) = {
        let mut state = holder.state();
        let record = holder.writer.snapshot();
        let reconnect = generation == record.highest_generation
            && record.instance.as_deref() == Some(instance.as_str());
        if generation <= record.highest_generation && !reconnect {
            drop(state);
            log_attachment_close(
                &holder.host_id,
                generation,
                None,
                AttachmentEnd::Reason("stale_generation"),
            );
            answer_and_close(
                &mut write,
                refused(
                    code::STALE_GENERATION,
                    format!(
                        "generation {generation} doesn't exceed {}",
                        record.highest_generation
                    ),
                ),
            )
            .await;
            return;
        }
        let written = holder.writer.update(|record| {
            record.highest_generation = generation;
            record.instance = Some(instance.clone());
            record.clone()
        });
        let record = match written {
            Ok(record) => record,
            Err(error) => {
                drop(state);
                let answer = refused(code::BAD_REQUEST, error.to_string());
                log_attachment_close(
                    &holder.host_id,
                    generation,
                    None,
                    AttachmentEnd::Write("record", error),
                );
                answer_and_close(&mut write, answer).await;
                return;
            }
        };
        if let Some(old) = state.attached.take() {
            let _ = old.sender.send(FromHolder::Revoked { generation }.into());
        }
        state.next_connection += 1;
        let connection = state.next_connection;
        // Plugin requests the displaced instance hadn't answered pass to this one, at its
        // generation, marked as sent before: the earlier attachment may have acted on one
        // before it went. The displaced one's late answers are then dropped.
        for (&id, pending) in &mut state.plugin_pending {
            pending.generation = generation;
            if let FromHolder::PluginRequest {
                generation: tagged,
                resent,
                ..
            } = &mut pending.request
            {
                *tagged = generation;
                *resent = true;
            }
            let _ = sender.send(Outgoing::Plugin(id, pending.reservation.clone()));
        }
        state.attached = Some(Attached {
            connection,
            generation,
            sender: sender.clone(),
            events: holder.control.is_some().then(|| event_sender.clone()),
            subscribed: false,
        });
        state.detached_since = None;
        let exit = state.exit.clone();
        (
            connection,
            FromHolder::Welcome {
                protocol: chosen,
                generation,
                record: Box::new(record),
                exit,
                ops: holder.open_ops(),
                // This generation's token for host calls; the displaced one's ends here,
                // and its reads still open are cancelled.
                proxy: holder.proxy.as_ref().map(|proxy| proxy.grant(generation)),
            },
        )
    };
    let mut log = AttachmentLog {
        host_id: &holder.host_id,
        generation,
        connection,
        end: None,
    };
    let delivers_exit = matches!(&welcome, FromHolder::Welcome { exit: Some(_), .. });
    if let Err(error) = protocol::send(&mut write, &welcome).await {
        log.end = Some(AttachmentEnd::Write("welcome", error));
        detach(&holder, connection);
        return;
    }
    if delivers_exit {
        // The host has ended, and this instance has now heard it.
        holder.done.notify_one();
    }
    // The receive below is a `select!` branch that loses whenever a message for the
    // instance is ready first, often while only part of the instance's next line has
    // arrived. Its reader keeps that part for the next turn of the loop.
    let mut lines = protocol::LineReader::default();
    let end = loop {
        tokio::select! {
            message = event_outbox.recv(), if holder.control.is_some() => {
                let Some(message) = message else { break AttachmentEnd::Reason("event_outbox_closed") };
                if let Err(error) = protocol::send(&mut write, &message).await {
                    break AttachmentEnd::Write("event", error);
                }
            }
            message = outbox.recv() => {
                let Some(message) = message else { break AttachmentEnd::Reason("outbox_closed") };
                let message = match message {
                    Outgoing::Message(message) => message,
                    Outgoing::Plugin(id, _reservation) => {
                        let request = holder.state().plugin_pending.get(&id)
                            .filter(|pending| pending.generation == generation)
                            .map(|pending| pending.request.clone());
                        if let Some(request) = request {
                            match tokio::time::timeout(super::limits::BODY_WITHIN, protocol::send(&mut write, &request)).await {
                                Ok(Ok(())) => {},
                                Ok(Err(error)) => break AttachmentEnd::Write("plugin_request", error),
                                Err(_) => break AttachmentEnd::Reason("plugin_request_write_timeout"),
                            }
                        }
                        continue;
                    }
                };
                let replacement = match &message {
                    FromHolder::Revoked { generation } => Some(*generation),
                    _ => None,
                };
                let exit = matches!(message, FromHolder::Exit(_));
                // If writing the exit notice fails, the next `hello` can still read it from the holder's state.
                if let Err(error) = protocol::send(&mut write, &message).await {
                    let stage = if replacement.is_some() { "revoked" } else if exit { "exit" } else { "outbox" };
                    break AttachmentEnd::Write(stage, error);
                }
                if exit {
                    holder.done.notify_one();
                }
                if let Some(generation) = replacement {
                    break AttachmentEnd::Replaced(generation);
                }
            }
            request = lines.receive::<_, ToHolder>(&mut reader) => {
                let request = match request {
                    Ok(Some(request)) => request,
                    Ok(None) => break AttachmentEnd::Reason("peer_eof"),
                    Err(error) => break AttachmentEnd::Read("request", error),
                };
                if let Some(answer) = on_attachment(&holder, connection, request, &sender) {
                    if let Err(error) = protocol::send(&mut write, &answer).await {
                        break AttachmentEnd::Write("reply", error);
                    }
                }
            }
        }
    };
    if matches!(
        &end,
        AttachmentEnd::Reason("peer_eof") | AttachmentEnd::Read("request", _)
    ) {
        // A test can hold the holder here without writing any queued replies.
        tokio::task::block_in_place(|| overrides::pause("holder:attachment_closing"));
    }
    log.end = Some(end);
    detach(&holder, connection);
}

/// The attachment on `connection` ended; the holder is detached unless a newer instance
/// attached meanwhile.
fn detach(holder: &Holder, connection: u64) {
    let mut state = holder.state();
    if state
        .attached
        .as_ref()
        .is_some_and(|attached| attached.connection == connection)
    {
        state.attached = None;
        state.detached_since = Some(Instant::now());
        // No instance to answer the plugin's requests in flight: tell the plugin the
        // module is recovering, as a new request would be told.
        for (_, pending) in std::mem::take(&mut state.plugin_pending) {
            let _ = pending.reply.send(PluginAnswer::recovering());
        }
        // Questions the host asked that the instance didn't answer: no one will now.
        if let Some(rpc) = holder.rpc.clone() {
            tokio::spawn(async move { rpc.cancel_open().await });
        }
    }
}

#[cfg(test)]
mod event_buffer_tests;

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn attachment_close_reasons_distinguish_bad_messages_without_logging_their_contents() {
        use super::{protocol, AttachmentEnd, ToHolder};

        let error = protocol::LineReader::default()
            .receive::<_, ToHolder>(&mut b"{\"type\":\"do_not_log_this\"}\n".as_slice())
            .await
            .unwrap_err();
        let diagnostic = AttachmentEnd::Read("request", error).to_string();
        assert!(diagnostic.starts_with("invalid_control_message stage=request category=Data "));
        assert!(!diagnostic.contains("do_not_log_this"));

        let error = protocol::LineReader::new(3)
            .receive::<_, ToHolder>(&mut b"1234\n".as_slice())
            .await
            .unwrap_err();
        assert_eq!(
            AttachmentEnd::Read("request", error).to_string(),
            "line_too_long stage=request"
        );
        assert_eq!(
            AttachmentEnd::Replaced(8).to_string(),
            "revoked replacement_generation=8"
        );
    }

    /// The production orphan bound is 15 minutes, and the holder looks at its keeper often
    /// enough to act on a keeper's death well within the notice margin.
    #[test]
    fn the_orphan_bound_and_the_watch_keep_their_production_values() {
        assert_eq!(super::ORPHAN_BOUND, std::time::Duration::from_secs(900));
        assert!(super::WATCH_POLL * 4 <= thalamus_host_supervisor::NOTICE_MARGIN);
    }

    /// A control-listener host's event larger than the bound is sent as a break in the
    /// stream (a catch-up), one at the bound is sent as it is.
    #[test]
    fn an_event_too_large_for_the_control_line_is_sent_as_a_break() {
        use super::{forwardable, EVENT_BYTES};
        let at = "x".repeat(EVENT_BYTES);
        assert_eq!(forwardable(Some(at.clone())), Some(at.into()));
        assert_eq!(forwardable(Some("x".repeat(EVENT_BYTES + 1))), None);
        assert_eq!(forwardable(None), None);
    }

    /// The largest plugin request the holder takes fits one control line once encoded,
    /// even with as many headers as the plugin listener takes, each needing escapes.
    #[test]
    fn the_largest_plugin_request_fits_a_control_line() {
        use super::super::{
            plugin::PLUGIN_BODY_BYTES,
            protocol::{FromHolder, MAX_LINE},
        };
        use base64::Engine;
        // hyper's default limit on a request's head is 400 KiB; every byte a quote.
        let request = FromHolder::PluginRequest {
            id: u64::MAX,
            generation: u64::MAX,
            method: "POST".into(),
            path: "/plugin/execute".into(),
            headers: vec![("x-big".into(), "\"".repeat(400 << 10))],
            body: base64::engine::general_purpose::STANDARD.encode(vec![0xff; PLUGIN_BODY_BYTES]),
            resent: true,
        };
        let line = serde_json::to_vec(&request).unwrap().len() + 1;
        assert!(line <= MAX_LINE, "{line} bytes against {MAX_LINE}");
    }

    /// A line-record host's longest event, a line cut to `RECORD_KEEP` bytes that each need
    /// the longest JSON escape there is (`\u0001`, six bytes), stays far inside the control
    /// line: about six times `RECORD_KEEP`, 6 MiB against 16.
    #[test]
    fn the_longest_line_record_event_fits_a_control_line() {
        use super::super::{protocol::MAX_LINE, rpc::RECORD_KEEP};
        let worst = super::event_message(u64::MAX, Some("\u{1}".repeat(RECORD_KEEP).into()));
        let line = serde_json::to_vec(&worst).unwrap().len() + 1;
        assert!(line <= 6 * RECORD_KEEP + 64, "{line}");
        assert!(line <= MAX_LINE, "{line} bytes against {MAX_LINE}");
    }

    /// Keeper-loss cleanup signals the host through its verified descriptor; on a system
    /// with no descriptors it falls back to the re-checked pid; with a descriptor that
    /// didn't verify it sends nothing at all.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_lost_keepers_host_is_signalled_only_through_its_pin() {
        use super::{signal_pinned, Pin};
        use std::cell::RefCell;
        use thalamus_harness::process_identity::{IdentityError, TERM};
        let sent = RefCell::new(Vec::new());
        let through = |pin: &&str, signal| {
            sent.borrow_mut().push((format!("through {pin}"), signal));
            Ok::<_, IdentityError>(true)
        };
        let by_pid = |signal| sent.borrow_mut().push(("by pid".to_owned(), signal));

        assert!(signal_pinned(
            &Pin::Pinned("the host's descriptor"),
            TERM,
            through,
            by_pid
        ));
        assert_eq!(
            sent.take(),
            [("through the host's descriptor".to_owned(), TERM)]
        );

        let none: Pin<&str> = Pin::NoHandle("pidfd_open: ENOSYS".into());
        assert!(signal_pinned(&none, TERM, through, by_pid));
        assert_eq!(sent.take(), [("by pid".to_owned(), TERM)]);

        let refused: Pin<&str> = Pin::Refused("its pid was reused before the open".into());
        assert!(!signal_pinned(&refused, TERM, through, by_pid));
        assert!(
            sent.take().is_empty(),
            "a host with a descriptor that didn't verify was signalled"
        );
    }
}
