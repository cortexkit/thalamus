//! The holder process: launched by the module, it launches the keeper and the host, serves
//! the control protocol, and ends when its host ends.
//!
//! Its main thread waits for the release, launches the keeper (from the main thread: on
//! Linux the keeper's parent-death signal follows the thread that launched it, and the main
//! thread lives as long as the holder), and only then starts the async runtime that serves
//! the control listener.

use super::overrides;
use super::protocol::{self, code, ExitNotice, FromHolder, ToHolder};
use super::record::{self, ExitReason, HostEntry, KeeperEntry, RecordWriter};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::io::{self, BufRead, Write};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use thalamus_harness::process_identity::{current_uid, read_identity, ProcessIdentity};
use thalamus_host_supervisor::{Environment, OwnerWatch, PreparedWatch, WatchOptions};
use tokio::io::BufReader;
use tokio::sync::mpsc;

/// How often the holder looks at its keeper and host. A host's exit, and a keeper's, is
/// acted on within this long of the moment it happened.
pub const WATCH_POLL: Duration = Duration::from_millis(50);

/// The launch spec the module hands its holder: one JSON line on the holder's stdin.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HolderSpec {
    pub host_id: String,
    /// The holders folder: the record, the secret, the logs and the stop report live here.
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
}

/// The holder's announcement on its stdout once it listens.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Ready {
    pub control_endpoint: String,
}

/// The module's release, on the holder's stdin after the spec.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Release {
    pub release: bool,
}

pub fn run() -> i32 {
    match run_inner() {
        Ok(code) => code,
        Err(error) => {
            eprintln!("holder_failed: {error}");
            1
        }
    }
}

fn run_inner() -> io::Result<i32> {
    let stdin = io::stdin();
    let mut lines = stdin.lock().lines();
    let spec: HolderSpec = match lines.next() {
        Some(line) => serde_json::from_str(&line?).map_err(io::Error::other)?,
        None => return Err(io::Error::other("no launch spec on stdin")),
    };
    if !record::valid_host_id(&spec.host_id) {
        return Err(io::Error::other(format!(
            "invalid host id {:?}",
            spec.host_id
        )));
    }
    let secret = super::secret::create(&record::secret_path(&spec.dir, &spec.host_id))?;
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
        eprintln!("holder_not_released: the module's release never came");
        return Ok(0);
    }
    let path = record::record_path(&spec.dir, &spec.host_id);
    let first = record::read_record(&path)?
        .ok_or_else(|| io::Error::other("the module wrote no record before the release"))?;
    if first.holder.identity.pid != std::process::id() {
        return Err(io::Error::other("the record names another holder"));
    }
    let writer = RecordWriter::new(path, first);
    let watch = launch_host(&spec, &writer)?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    runtime.block_on(serve(spec, writer, secret, listener, watch))
}

/// A child's identity, read while it can't be reaped by anyone but its parent, so its pid
/// names it; it must belong to this user.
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

/// Launch the keeper, then the host under it, recording each before the next step: the
/// keeper before it forks the host, the host before it runs. Runs on the main thread.
fn launch_host(spec: &HolderSpec, writer: &RecordWriter) -> io::Result<OwnerWatch> {
    let mut command = std::process::Command::new(&spec.program);
    command.args(&spec.args);
    if spec.env_clear {
        command.env_clear();
    }
    command.envs(&spec.env);
    if let Some(cwd) = &spec.cwd {
        command.current_dir(cwd);
    }
    let log = {
        let mut options = std::fs::OpenOptions::new();
        options.create(true).append(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        options.open(record::host_log_path(&spec.dir, &spec.host_id))?
    };
    // The host's own stdio: the holder's stdout and stderr are the module's pipe and log,
    // which the host must never hold.
    command
        .stdin(std::process::Stdio::null())
        .stdout(log.try_clone()?)
        .stderr(log);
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
    let prepared = PreparedWatch::install_with(
        &mut command,
        &executable,
        identity,
        &[],
        environment,
        &options,
    )?;
    let keeper = command.spawn()?;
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
    overrides::pause("holder:after_host_capture");
    writer.update(|record| {
        record.host = Some(HostEntry {
            identity: host,
            kind: spec.kind.clone(),
        })
    })?;
    overrides::pause("holder:after_host_record");
    watch.start()?;
    Ok(watch)
}

/// The instance attached now.
struct Attached {
    connection: u64,
    sender: mpsc::UnboundedSender<FromHolder>,
}

#[derive(Default)]
struct State {
    attached: Option<Attached>,
    /// The host's end, kept for the next instance while none is attached.
    pending_exit: Option<ExitNotice>,
    /// Why the holder is ending its host, once it decided to.
    stopping: Option<ExitReason>,
    /// The host has ended; the holder exits once its notice is delivered.
    ended: bool,
    next_connection: u64,
}

struct Holder {
    host_id: String,
    secret: String,
    writer: RecordWriter,
    watch: Mutex<OwnerWatch>,
    state: Mutex<State>,
    /// Signalled once the holder may exit.
    done: tokio::sync::Notify,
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
    fn fence(&self, generation: u64) -> Result<(), (&'static str, String)> {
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

    /// Have the keeper stop the host, for `reason`: SIGTERM to the host's pid, SIGKILL 500 ms
    /// later, then reap. The host's end is then reported by the watcher like any other.
    fn stop_host(&self, reason: ExitReason) {
        {
            let mut state = self.state();
            if state.stopping.is_some() || state.ended {
                return;
            }
            state.stopping = Some(reason);
        }
        self.watch
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .close_owner();
    }

    /// The host has ended for `reason`: record it, then deliver the notice to the attached
    /// instance, or keep it for the next one.
    fn host_ended(&self, reason: ExitReason, status: Option<i32>) {
        let notice = ExitNotice { reason, status };
        if let Err(error) = self.writer.update(|record| {
            record.stopped = true;
            record.exit_reason = Some(reason);
            record.exit_status = status;
        }) {
            eprintln!("holder_record_write_failed: {error}");
        }
        let mut state = self.state();
        state.ended = true;
        // The attached instance's connection writes the notice and then lets the holder
        // exit; with none attached the notice waits for the next `hello`.
        let handed = state.attached.as_ref().is_some_and(|attached| {
            attached
                .sender
                .send(FromHolder::Exit(notice.clone()))
                .is_ok()
        });
        if !handed {
            state.pending_exit = Some(notice);
        }
    }
}

async fn serve(
    spec: HolderSpec,
    writer: RecordWriter,
    secret: String,
    listener: std::net::TcpListener,
    watch: OwnerWatch,
) -> io::Result<i32> {
    listener.set_nonblocking(true)?;
    let listener = tokio::net::TcpListener::from_std(listener)?;
    let holder = Arc::new(Holder {
        host_id: spec.host_id.clone(),
        secret,
        writer,
        watch: Mutex::new(watch),
        state: Mutex::new(State::default()),
        done: tokio::sync::Notify::new(),
    });
    let watcher = tokio::spawn(watch_host(holder.clone()));
    let accepter = {
        let holder = holder.clone();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(connection(holder.clone(), stream));
            }
        })
    };
    holder.done.notified().await;
    // Give the delivered notice a moment to leave, then wait for the keeper to finish its
    // ladder and exit, so the holder never leaves before its keeper.
    tokio::time::sleep(Duration::from_millis(100)).await;
    accepter.abort();
    watcher.abort();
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
    Ok(0)
}

/// Follow the host through its keeper: the keeper reports the host's exit with its status.
async fn watch_host(holder: Arc<Holder>) {
    loop {
        tokio::time::sleep(WATCH_POLL).await;
        let exit = holder
            .watch
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .peek_exit();
        match exit {
            Ok(Some(status)) => {
                use std::os::unix::process::ExitStatusExt;
                let reason = holder.state().stopping.unwrap_or(ExitReason::HostExited);
                holder.host_ended(reason, Some(status.into_raw()));
                return;
            }
            Ok(None) => {}
            Err(error) => {
                eprintln!("holder_keeper_notice_failed: {error}");
            }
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
    }
}

async fn connection(holder: Arc<Holder>, stream: tokio::net::TcpStream) {
    let (read, mut write) = stream.into_split();
    let mut reader = BufReader::new(read);
    let nonce = super::secret::random_hex(16);
    let challenge = FromHolder::Challenge {
        nonce: nonce.clone(),
        protocols: super::HOLDER_PROTOCOLS
            .iter()
            .map(|p| (*p).into())
            .collect(),
        host_id: holder.host_id.clone(),
    };
    if protocol::send(&mut write, &challenge).await.is_err() {
        return;
    }
    let first: ToHolder = match protocol::receive(&mut reader).await {
        Ok(Some(first)) => first,
        Ok(None) => return,
        Err(error) => {
            answer_and_close(&mut write, refused(code::BAD_REQUEST, error.to_string())).await;
            return;
        }
    };
    let Some((chosen, proof)) = first.credentials() else {
        answer_and_close(
            &mut write,
            refused(code::BAD_REQUEST, "the first message carries no proof"),
        )
        .await;
        return;
    };
    if !super::HOLDER_PROTOCOLS.contains(&chosen) {
        answer_and_close(
            &mut write,
            refused(
                code::PROTOCOL_UNSUPPORTED,
                format!("this holder serves {:?}", super::HOLDER_PROTOCOLS),
            ),
        )
        .await;
        return;
    }
    if !super::secret::verify(&holder.secret, &nonce, proof) {
        answer_and_close(
            &mut write,
            refused(code::BAD_PROOF, "the proof doesn't match"),
        )
        .await;
        return;
    }
    let chosen = chosen.to_owned();
    match first {
        ToHolder::Describe { .. } => {
            let message = FromHolder::Described {
                protocol: chosen,
                record: Box::new(holder.writer.snapshot()),
                host_alive: holder.host_alive(),
                exit: holder.state().pending_exit.clone(),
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
            ..
        } => attach(holder, chosen, instance, generation, reader, write).await,
    }
}

/// A fenced stop: refused below or above the attached generation, otherwise the host is
/// stopped with the keeper's ladder.
fn stop(holder: &Holder, id: Option<u64>, reason: &str, generation: u64) -> FromHolder {
    if let Err((code, message)) = holder.fence(generation) {
        return refused(code, message);
    }
    eprintln!("holder_stop: reason={reason} generation={generation}");
    holder.stop_host(ExitReason::Stopped);
    FromHolder::Reply {
        id: id.unwrap_or(0),
        result: serde_json::json!({"stopping": true}),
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
    let (connection, welcome) = {
        let mut state = holder.state();
        let record = holder.writer.snapshot();
        let reconnect = generation == record.highest_generation
            && record.instance.as_deref() == Some(instance.as_str());
        if generation <= record.highest_generation && !reconnect {
            drop(state);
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
                answer_and_close(&mut write, refused(code::BAD_REQUEST, error.to_string())).await;
                return;
            }
        };
        if let Some(old) = state.attached.take() {
            let _ = old.sender.send(FromHolder::Revoked { generation });
        }
        state.next_connection += 1;
        let connection = state.next_connection;
        state.attached = Some(Attached { connection, sender });
        let exit = state.pending_exit.take();
        (
            connection,
            FromHolder::Welcome {
                protocol: chosen,
                generation,
                record: Box::new(record),
                exit,
            },
        )
    };
    let delivers_exit = matches!(&welcome, FromHolder::Welcome { exit: Some(_), .. });
    if protocol::send(&mut write, &welcome).await.is_err() {
        detach(&holder, connection);
        return;
    }
    if delivers_exit {
        // The host ended while no instance was attached; this one has now heard it.
        holder.done.notify_one();
    }
    loop {
        tokio::select! {
            message = outbox.recv() => {
                let Some(message) = message else { break };
                let revoked = matches!(message, FromHolder::Revoked { .. });
                let exit = matches!(message, FromHolder::Exit(_));
                let sent = protocol::send(&mut write, &message).await;
                if exit {
                    if sent.is_ok() {
                        holder.done.notify_one();
                    } else {
                        // Not delivered: keep it for the next instance.
                        if let FromHolder::Exit(notice) = message {
                            holder.state().pending_exit = Some(notice);
                        }
                    }
                }
                if sent.is_err() || revoked {
                    break;
                }
            }
            request = protocol::receive::<_, ToHolder>(&mut reader) => {
                let request = match request {
                    Ok(Some(request)) => request,
                    Ok(None) | Err(_) => break,
                };
                let answer = match request {
                    ToHolder::Stop { id, reason, generation, .. } => stop(&holder, id, &reason, generation),
                    ToHolder::Describe { .. } | ToHolder::Hello { .. } => refused(
                        code::BAD_REQUEST,
                        "describe and hello open a connection of their own",
                    ),
                };
                if protocol::send(&mut write, &answer).await.is_err() {
                    break;
                }
            }
        }
    }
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
    }
}
