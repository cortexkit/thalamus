//! Owns a private, authenticated loopback OpenCode server and its durable process ledger.
//! Attachments to someone else's endpoint do not grant this module kill authority.

use std::fmt;
use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use base64::Engine;
use bytes::Bytes;
use http_body_util::{BodyExt, Empty, Limited};
use hyper::Request;
use hyper_util::rt::TokioIo;
use rand::RngCore;
use serde::{Deserialize, Serialize};

mod identity;
#[cfg(any(target_os = "linux", target_os = "macos"))]
mod logging;
pub use identity::ProcessIdentity;
use identity::{current_uid, read_identity, signal_checked};

pub const ACCEPTED_VERSIONS: &[&str] = &["1.18.35"];
pub const STARTUP_BUDGET: Duration = Duration::from_secs(30);
pub const SHUTDOWN_GRACE: Duration = Duration::from_secs(5);
const MODULE: &str = "thalamus-harness-opencode";
const RECORD_PREFIX: &str = "opencode-host-";
const STARTUP_LOG_FILE: &str = "server.log";

#[derive(Clone)]
pub struct ServerEndpoint {
    pub base_url: String,
    pub password: String,
}

impl fmt::Debug for ServerEndpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServerEndpoint")
            .field("base_url", &self.base_url)
            .field("password", &"[redacted]")
            .finish()
    }
}

#[derive(Clone, Debug)]
pub struct HostConfig {
    /// An explicit executable path avoids resolving an operator-controlled PATH after launch.
    pub executable: PathBuf,
    /// A dedicated directory for this launch, including HOME, XDG roots and working directory.
    pub state_dir: PathBuf,
    pub inventory_dir: PathBuf,
}

#[derive(Clone)]
pub struct BridgeLaunch {
    pub plugin: PathBuf,
    pub url: String,
    pub token: String,
    /// Provider configuration is supplied by the module, never inherited from the operator.
    pub providers: serde_json::Value,
    pub magic_context: Option<MagicContextLaunch>,
    pub native_tools: bool,
}

#[derive(Clone, Debug, serde::Serialize)]
pub struct MagicContextLaunch {
    pub host_runner: PathBuf,
    pub project_root: PathBuf,
    pub connection_file: PathBuf,
    pub storage_dir: PathBuf,
    pub config_path: PathBuf,
}

#[derive(Debug)]
pub enum HostError {
    UnsupportedPlatform,
    Io(io::Error),
    StartupTimeout,
    ChildExited,
    AuthenticationRejected,
    Health(String),
    VersionRefused(String),
    IdentityMismatch(u32),
    InvalidRecord(String),
    ShutdownTimeout(u32),
    Worker(String),
    ReadinessFailed {
        cause: Box<HostError>,
        log_path: PathBuf,
    },
}

impl fmt::Display for HostError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnsupportedPlatform => {
                write!(f, "OpenCode host lifecycle is unsupported on this platform")
            }
            Self::Io(e) => write!(f, "OpenCode host I/O: {e}"),
            Self::StartupTimeout => write!(f, "OpenCode startup exceeded its 30 second budget"),
            Self::ChildExited => write!(f, "OpenCode exited before admission"),
            Self::AuthenticationRejected => {
                write!(f, "OpenCode rejected the private server password")
            }
            Self::Health(e) => write!(f, "OpenCode health protocol: {e}"),
            Self::VersionRefused(v) => {
                write!(f, "OpenCode version {v:?} is not in the accepted set")
            }
            Self::IdentityMismatch(pid) => write!(f, "refusing to signal ambiguous process {pid}"),
            Self::InvalidRecord(e) => write!(f, "invalid OpenCode inventory: {e}"),
            Self::ShutdownTimeout(pid) => write!(f, "process {pid} remained after SIGKILL"),
            Self::Worker(e) => write!(f, "OpenCode lifecycle worker: {e}"),
            Self::ReadinessFailed { cause, log_path } => {
                write!(f, "{cause}; startup diagnostics: {}", log_path.display())
            }
        }
    }
}
impl std::error::Error for HostError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::ReadinessFailed { cause, .. } => Some(cause.as_ref()),
            _ => None,
        }
    }
}
impl From<io::Error> for HostError {
    fn from(value: io::Error) -> Self {
        Self::Io(value)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostRecord {
    pub module: String,
    pub schema: u32,
    pub launch: String,
    pub process: ProcessIdentity,
    pub owner: ProcessIdentity,
    pub executable: PathBuf,
    pub arguments: Vec<String>,
    pub port: u16,
    pub state_dir: PathBuf,
}

pub struct HostHandle {
    endpoint: ServerEndpoint,
    process: Option<OwnedProcess>,
}

struct OwnedProcess {
    child: Child,
    record: HostRecord,
    record_path: PathBuf,
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    _log: logging::StartupLog,
}

impl HostHandle {
    pub fn endpoint(&self) -> &ServerEndpoint {
        &self.endpoint
    }
    pub fn record(&self) -> Option<&HostRecord> {
        self.process.as_ref().map(|p| &p.record)
    }
    pub fn record_path(&self) -> Option<&Path> {
        self.process.as_ref().map(|p| p.record_path.as_path())
    }

    pub fn log_path(&self) -> Option<PathBuf> {
        self.process
            .as_ref()
            .map(|p| p.record.state_dir.join(STARTUP_LOG_FILE))
    }

    /// Waits for termination and removes the inventory only after the owned process is gone.
    pub async fn shutdown(&mut self) -> Result<(), HostError> {
        if let Some(process) = self.process.take() {
            tokio::task::spawn_blocking(move || process.stop())
                .await
                .map_err(|e| HostError::Worker(e.to_string()))??;
        }
        Ok(())
    }
}

impl Drop for HostHandle {
    fn drop(&mut self) {
        if let Some(process) = self.process.take() {
            // Cancellation must not leak a host or block the async control loop for the TERM grace.
            // Failed cleanup leaves the durable record for the next owner's startup sweep.
            let _ = std::thread::Builder::new()
                .name("opencode-reaper".into())
                .spawn(move || {
                    let _ = process.stop();
                });
        }
    }
}

impl OwnedProcess {
    fn stop(mut self) -> Result<(), HostError> {
        terminate(&self.record, || self.child.try_wait().map(|_| ()))?;
        self.child.try_wait()?;
        remove_record(&self.record_path)
    }
}

/// Starts only a new owned server, never an attachment or the operator's port 9999.
/// Sweeps the inventory first; spawn, readiness and the version gate share one deadline.
pub async fn start(config: HostConfig) -> Result<HostHandle, HostError> {
    let deadline = tokio::time::Instant::now() + STARTUP_BUDGET;
    let spawned = tokio::task::spawn_blocking(move || prepare_spawn(config));
    // The blocking task returns an RAII handle: even if spawn outlives the deadline, its
    // discarded result is cleaned up rather than admitting an unobserved server.
    let handle = tokio::time::timeout_at(deadline, spawned)
        .await
        .map_err(|_| HostError::StartupTimeout)?
        .map_err(|e| HostError::Worker(e.to_string()))??;
    admit(handle, deadline).await
}

/// Starts the private host with a plugin that refuses unadmitted model/tool steps, passing
/// its module URL and bearer token explicitly. The version probe is isolated too: even this
/// short command must not read the operator's configuration.
pub async fn start_managed(
    config: HostConfig,
    bridge: BridgeLaunch,
) -> Result<HostHandle, HostError> {
    let deadline = tokio::time::Instant::now() + STARTUP_BUDGET;
    fs::read(&bridge.plugin)?;
    if let Some(mc) = &bridge.magic_context {
        if [
            &mc.host_runner,
            &mc.project_root,
            &mc.connection_file,
            &mc.storage_dir,
            &mc.config_path,
        ]
        .iter()
        .any(|path| !path.is_absolute())
        {
            return Err(HostError::Worker(
                "Magic Context launch paths must be absolute".into(),
            ));
        }
        fs::read(&mc.host_runner)?;
    }
    let probe_root = config.state_dir.with_extension("version");
    fs::create_dir(&probe_root)?;
    private_dir(&probe_root)?;
    struct VersionHome(PathBuf);
    impl Drop for VersionHome {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    let _probe_home = VersionHome(probe_root.clone());
    let mut probe = tokio::process::Command::new(fs::canonicalize(&config.executable)?);
    probe
        .arg("--version")
        .current_dir(&probe_root)
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("HOME", &probe_root)
        .env("XDG_CONFIG_HOME", probe_root.join("config"))
        .env("XDG_DATA_HOME", probe_root.join("data"))
        .env("XDG_STATE_HOME", probe_root.join("state"))
        .env("XDG_CACHE_HOME", probe_root.join("cache"))
        .env("OPENCODE_DISABLE_AUTOUPDATE", "true")
        .stdin(Stdio::null())
        .kill_on_drop(true);
    let output = tokio::time::timeout_at(deadline, probe.output())
        .await
        .map_err(|_| HostError::StartupTimeout)??;
    let version = String::from_utf8_lossy(&output.stdout).trim().to_owned();
    if !output.status.success() || !ACCEPTED_VERSIONS.contains(&version.as_str()) {
        return Err(HostError::VersionRefused(version));
    }
    let expected = version.clone();
    let spawned = tokio::task::spawn_blocking(move || {
        prepare_spawn_inner(
            config,
            Some((bridge, version)),
            #[cfg(test)]
            None,
        )
    });
    let handle = tokio::time::timeout_at(deadline, spawned)
        .await
        .map_err(|_| HostError::StartupTimeout)?
        .map_err(|e| HostError::Worker(e.to_string()))??;
    let mut handle = admit(handle, deadline).await?;
    if handle.endpoint.health_version().await? != expected {
        handle.shutdown().await?;
        return Err(HostError::Health(
            "executable and server versions disagree".into(),
        ));
    }
    Ok(handle)
}

async fn admit(
    mut handle: HostHandle,
    deadline: tokio::time::Instant,
) -> Result<HostHandle, HostError> {
    let admitted = tokio::time::timeout_at(deadline, wait_ready(&mut handle))
        .await
        .unwrap_or(Err(HostError::StartupTimeout));
    if let Err(error) = admitted {
        let log_path = handle
            .log_path()
            .expect("a spawned host has a private log path");
        let cause = handle.shutdown().await.err().unwrap_or(error);
        return Err(HostError::ReadinessFailed {
            cause: Box::new(cause),
            log_path,
        });
    }
    Ok(handle)
}

async fn wait_ready(handle: &mut HostHandle) -> Result<(), HostError> {
    loop {
        let process = handle.process.as_mut().ok_or(HostError::ChildExited)?;
        if process.child.try_wait()?.is_some() {
            return Err(HostError::ChildExited);
        }
        match handle.endpoint.health_version().await {
            Ok(version) => {
                if !ACCEPTED_VERSIONS.contains(&version.as_str()) {
                    return Err(HostError::VersionRefused(version));
                }
                if handle.process.as_mut().unwrap().child.try_wait()?.is_some() {
                    return Err(HostError::ChildExited);
                }
                return Ok(());
            }
            Err(HostError::Io(_)) | Err(HostError::Health(_)) => {}
            Err(error) => return Err(error),
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

impl ServerEndpoint {
    /// Authenticated health is authoritative; listening log lines never admit a server.
    pub async fn health_version(&self) -> Result<String, HostError> {
        tokio::time::timeout(Duration::from_secs(5), self.read_health())
            .await
            .unwrap_or_else(|_| Err(HostError::Health("health request timed out".into())))
    }

    async fn read_health(&self) -> Result<String, HostError> {
        let uri: hyper::Uri = format!("{}/global/health", self.base_url)
            .parse()
            .map_err(|e: hyper::http::uri::InvalidUri| HostError::Health(e.to_string()))?;
        if uri.scheme_str() != Some("http") || uri.host() != Some("127.0.0.1") {
            return Err(HostError::Health(
                "health endpoint must be IPv4 loopback HTTP".into(),
            ));
        }
        let port = uri
            .port_u16()
            .ok_or_else(|| HostError::Health("missing port".into()))?;
        let stream = tokio::net::TcpStream::connect(("127.0.0.1", port)).await?;
        let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .map_err(|e| HostError::Health(e.to_string()))?;
        let connection = ConnectionTask(tokio::spawn(async move {
            let _ = connection.await;
        }));
        let auth =
            base64::engine::general_purpose::STANDARD.encode(format!("opencode:{}", self.password));
        let request = Request::builder()
            .uri("/global/health")
            .header("Host", format!("127.0.0.1:{port}"))
            .header("Authorization", format!("Basic {auth}"))
            .body(Empty::<Bytes>::new())
            .map_err(|e| HostError::Health(e.to_string()))?;
        let response = sender
            .send_request(request)
            .await
            .map_err(|e| HostError::Health(e.to_string()))?;
        if response.status() == 401 || response.status() == 403 {
            return Err(HostError::AuthenticationRejected);
        }
        if response.status() != 200 {
            return Err(HostError::Health(format!("HTTP {}", response.status())));
        }
        let body = Limited::new(response.into_body(), 16 * 1024)
            .collect()
            .await
            .map_err(|e| HostError::Health(e.to_string()))?
            .to_bytes();
        drop(connection);
        #[derive(Deserialize)]
        struct Health {
            healthy: bool,
            version: String,
        }
        let health: Health =
            serde_json::from_slice(&body).map_err(|e| HostError::Health(e.to_string()))?;
        if !health.healthy {
            return Err(HostError::Health("server reports unhealthy".into()));
        }
        Ok(health.version)
    }
}

struct ConnectionTask(tokio::task::JoinHandle<()>);
impl Drop for ConnectionTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

fn random_token() -> String {
    let mut bytes = [0u8; 32];
    rand::rngs::OsRng.fill_bytes(&mut bytes);
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
type InitialIdentityReader =
    Box<dyn FnOnce(u32) -> Result<Option<ProcessIdentity>, HostError> + Send>;

fn prepare_spawn(config: HostConfig) -> Result<HostHandle, HostError> {
    prepare_spawn_inner(
        config,
        None,
        #[cfg(test)]
        None,
    )
}

fn prepare_spawn_inner(
    config: HostConfig,
    bridge: Option<(BridgeLaunch, String)>,
    #[cfg(test)] initial_reader: Option<InitialIdentityReader>,
) -> Result<HostHandle, HostError> {
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = config;
        return Err(HostError::UnsupportedPlatform);
    }
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        use std::os::unix::process::CommandExt;
        let owner = read_identity(std::process::id())?.ok_or(HostError::ChildExited)?;
        private_dir(&config.inventory_dir)?;
        sweep_sync(&config.inventory_dir)?;
        // Reject an existing launch directory rather than reuse sessions or someone else's config.
        fs::create_dir(&config.state_dir)?;
        private_dir(&config.state_dir)?;
        let state_dir = fs::canonicalize(&config.state_dir)?;
        let executable = fs::canonicalize(&config.executable)?;
        let inventory_dir = fs::canonicalize(&config.inventory_dir)?;
        for name in ["home", "config", "data", "state", "cache", "work"] {
            private_dir(&state_dir.join(name))?;
        }
        let config_path = state_dir.join("opencode.json");
        let mut file = private_file(&config_path)?;
        let mut settings =
            serde_json::json!({"$schema":"https://opencode.ai/config.json","enabled_providers":[]});
        if let Some((launch, _)) = &bridge {
            let plugin = fs::canonicalize(&launch.plugin)?;
            fs::read(&plugin)?;
            let path = plugin
                .to_str()
                .ok_or_else(|| HostError::Health("plugin path is not UTF-8".into()))?;
            let encoded: String = path
                .bytes()
                .map(|b| {
                    if b.is_ascii_alphanumeric() || b"/-_.~".contains(&b) {
                        (b as char).to_string()
                    } else {
                        format!("%{b:02X}")
                    }
                })
                .collect();
            let uri = format!("file://{encoded}");
            if !launch.providers.is_object() {
                return Err(HostError::Health(
                    "provider configuration must be an object".into(),
                ));
            }
            for key in ["provider", "model", "enabled_providers"] {
                if let Some(value) = launch.providers.get(key) {
                    settings[key] = value.clone();
                }
            }
            settings["plugin"] = serde_json::json!([uri]);
        }
        serde_json::to_writer(&mut file, &settings)
            .map_err(|e| HostError::Health(e.to_string()))?;
        file.sync_all()?;
        let listener = std::net::TcpListener::bind(("127.0.0.1", 0))?;
        let port = listener.local_addr()?.port();
        if port == 9999 {
            return Err(HostError::Health("reserved operator port".into()));
        }
        let arguments = serve_arguments(port);
        let password = random_token();
        let launch = random_token();
        let log_path = state_dir.join(STARTUP_LOG_FILE);
        let (log, stdout, stderr) = logging::StartupLog::open(
            &log_path,
            &password,
            bridge.as_ref().map(|(b, _)| b.token.as_str()),
        )?;
        let mut command = Command::new(&executable);
        command
            .args(&arguments)
            .current_dir(state_dir.join("work"))
            .stdin(Stdio::null())
            .stdout(stdout)
            .stderr(stderr)
            .process_group(0);
        // SUBC_* identifies the daemon-supervised harness module, not its OpenCode child.
        // Remove that identity so Magic Context opens an independent direct-client route.
        // Inherited OpenCode settings and provider keys must not affect this private server.
        // Replacing HOME/XDG keeps user plugins, configuration and sessions out of its state.
        for (key, _) in std::env::vars_os() {
            if key.to_string_lossy().starts_with("OPENCODE_")
                || key.to_string_lossy().starts_with("SUBC_")
                || key.to_string_lossy().starts_with("MAGIC_CONTEXT_")
                || key.to_string_lossy().starts_with("THALAMUS_MAGIC_CONTEXT_")
                || key.to_string_lossy().starts_with("THALAMUS_BRIDGE_")
                || key == "THALAMUS_NATIVE_TOOLS"
                || key == "THALAMUS_OPENCODE_VERSION"
                || key == "OPENAI_API_KEY"
                || key == "ANTHROPIC_API_KEY"
            {
                command.env_remove(key);
            }
        }
        command
            .env("HOME", state_dir.join("home"))
            .env("XDG_CONFIG_HOME", state_dir.join("config"))
            .env("XDG_DATA_HOME", state_dir.join("data"))
            .env("XDG_STATE_HOME", state_dir.join("state"))
            .env("XDG_CACHE_HOME", state_dir.join("cache"))
            .env("OPENCODE_CONFIG", config_path)
            .env("OPENCODE_DISABLE_AUTOUPDATE", "true")
            .env("OPENCODE_DISABLE_DEFAULT_PLUGINS", "true")
            .env("OPENCODE_SERVER_PASSWORD", &password);
        if let Some((launch, version)) = &bridge {
            command
                .env("THALAMUS_BRIDGE_URL", &launch.url)
                .env("THALAMUS_BRIDGE_TOKEN", &launch.token)
                .env("THALAMUS_OPENCODE_VERSION", version);
            if launch.native_tools {
                command.env("THALAMUS_NATIVE_TOOLS", "true");
            }
            if let Some(mc) = &launch.magic_context {
                command
                    .env("THALAMUS_MAGIC_CONTEXT_HOST_RUNNER", &mc.host_runner)
                    .env("MAGIC_CONTEXT_STORAGE_DIR", &mc.storage_dir)
                    .env("MAGIC_CONTEXT_CONFIG_PATH", &mc.config_path);
            }
        }
        // OpenCode cannot inherit our temporary listening socket, so release its chosen port
        // before spawn. If another listener claims the port, it cannot pass authenticated
        // readiness without this launch's unpredictable password.
        drop(listener);
        let mut child = command.spawn()?;
        #[cfg(test)]
        let initial_identity = match initial_reader {
            Some(reader) => reader(child.id()),
            None => read_identity(child.id()),
        };
        #[cfg(not(test))]
        let initial_identity = read_identity(child.id());
        let process = match initial_identity {
            Ok(Some(identity)) => identity,
            Ok(None) => {
                let _ = child.wait();
                return Err(HostError::ReadinessFailed {
                    cause: Box::new(HostError::ChildExited),
                    log_path,
                });
            }
            Err(error) => {
                reap_uninventoried_child(&mut child)?;
                return Err(HostError::ReadinessFailed {
                    cause: Box::new(error),
                    log_path,
                });
            }
        };
        let record = HostRecord {
            module: MODULE.into(),
            schema: 1,
            launch,
            process,
            owner,
            executable,
            arguments,
            port,
            state_dir,
        };
        let record_path = inventory_dir.join(format!("{RECORD_PREFIX}{}.json", record.launch));
        let mut handle = HostHandle {
            endpoint: ServerEndpoint {
                base_url: format!("http://127.0.0.1:{port}"),
                password,
            },
            process: Some(OwnedProcess {
                child,
                record,
                record_path,
                _log: log,
            }),
        };
        let process = handle.process.as_ref().unwrap();
        if let Err(error) = persist_record(&process.record_path, &process.record) {
            // An inventory write failure must never admit an untracked host.
            if let Some(process) = handle.process.take() {
                process.stop()?;
            }
            return Err(error);
        }
        Ok(handle)
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn reap_uninventoried_child(child: &mut Child) -> Result<(), HostError> {
    // The unreaped Child reserves its PID and its private group number, even if the
    // initial kernel identity read failed. Never use this exception for ledger recovery.
    let signalled = unsafe { libc::killpg(child.id() as i32, libc::SIGKILL) };
    if signalled != 0 {
        let error = io::Error::last_os_error();
        if error.raw_os_error() != Some(libc::ESRCH) {
            return Err(error.into());
        }
    }
    child.wait()?;
    Ok(())
}

fn serve_arguments(port: u16) -> Vec<String> {
    [
        "serve",
        "--hostname",
        "127.0.0.1",
        "--port",
        &port.to_string(),
        "--print-logs",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect()
}

fn private_dir(path: &Path) -> Result<(), HostError> {
    fs::create_dir_all(path)?;
    let metadata = fs::symlink_metadata(path)?;
    if !metadata.is_dir() || metadata.file_type().is_symlink() {
        return Err(HostError::InvalidRecord(
            "directory is not a real directory".into(),
        ));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        if metadata.uid() != current_uid()? {
            return Err(HostError::InvalidRecord("foreign directory owner".into()));
        }
        fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

fn private_file(path: &Path) -> io::Result<fs::File> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path)
}

fn persist_record(path: &Path, record: &HostRecord) -> Result<(), HostError> {
    let temporary = path.with_extension("pending");
    let mut file = private_file(&temporary)?;
    serde_json::to_writer(&mut file, record)
        .map_err(|e| HostError::InvalidRecord(e.to_string()))?;
    file.write_all(b"\n")?;
    file.sync_all()?;
    fs::rename(&temporary, path)?;
    fs::File::open(path.parent().unwrap())?.sync_all()?;
    Ok(())
}

fn remove_record(path: &Path) -> Result<(), HostError> {
    match fs::remove_file(path) {
        Ok(()) => {
            fs::File::open(path.parent().unwrap())?.sync_all()?;
            Ok(())
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e.into()),
    }
}

fn terminate(
    record: &HostRecord,
    mut reap: impl FnMut() -> io::Result<()>,
) -> Result<(), HostError> {
    if !signal_checked(&record.process, identity::TERM)? {
        return Ok(());
    }
    let deadline = Instant::now() + SHUTDOWN_GRACE;
    loop {
        reap()?;
        if read_identity(record.process.pid)?.is_none() {
            return Ok(());
        }
        if Instant::now() >= deadline {
            break;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    signal_checked(&record.process, identity::KILL)?;
    let deadline = Instant::now() + Duration::from_secs(1);
    loop {
        reap()?;
        if read_identity(record.process.pid)?.is_none() {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(HostError::ShutdownTimeout(record.process.pid));
        }
        std::thread::sleep(Duration::from_millis(25));
    }
}

#[derive(Default, Debug)]
pub struct SweepReport {
    pub reaped: usize,
    pub removed: usize,
    /// Records from other modules/users, malformed or unreadable records, and mismatched
    /// process identities are retained without signalling their processes.
    pub refused: Vec<PathBuf>,
}

/// Reaps only this module's identity-matching inventory whose recorded owner is no longer alive.
/// Also runs at startup; a live owner retains exclusive shutdown authority.
pub async fn sweep(inventory_dir: PathBuf) -> Result<SweepReport, HostError> {
    tokio::task::spawn_blocking(move || sweep_sync(&inventory_dir))
        .await
        .map_err(|e| HostError::Worker(e.to_string()))?
}

fn is_our_record(path: &Path, record: &HostRecord) -> bool {
    record.module == MODULE
        && record.schema == 1
        && record.launch.len() == 64
        && record.launch.bytes().all(|b| b.is_ascii_hexdigit())
        && path.file_name().and_then(|s| s.to_str())
            == Some(format!("{RECORD_PREFIX}{}.json", record.launch).as_str())
        && record.process.uid == current_uid().unwrap_or(u32::MAX)
        && record.owner.uid == record.process.uid
        && record.process.pid > 1
        && record.process.group == record.process.pid
        && record.port != 0
        && record.port != 9999
        && record.executable.is_absolute()
        && record.state_dir.is_absolute()
        && record.arguments == serve_arguments(record.port)
}

fn sweep_sync(inventory_dir: &Path) -> Result<SweepReport, HostError> {
    current_uid()?;
    if !inventory_dir.exists() {
        return Ok(SweepReport::default());
    }
    private_dir(inventory_dir)?;
    let mut report = SweepReport::default();
    for entry in fs::read_dir(inventory_dir)? {
        let entry = entry?;
        let path = entry.path();
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if !name.starts_with(RECORD_PREFIX) || !name.ends_with(".json") {
            continue;
        }
        let record = (|| -> Result<HostRecord, HostError> {
            let metadata = fs::symlink_metadata(&path)?;
            if !metadata.is_file()
                || metadata.file_type().is_symlink()
                || metadata.len() > 16 * 1024
            {
                return Err(HostError::InvalidRecord(
                    "record must be a small regular file".into(),
                ));
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                if metadata.uid() != current_uid()? {
                    return Err(HostError::InvalidRecord("foreign record owner".into()));
                }
            }
            serde_json::from_slice(&fs::read(&path)?)
                .map_err(|e| HostError::InvalidRecord(e.to_string()))
        })();
        let record = match record {
            Ok(record) => record,
            Err(_) => {
                report.refused.push(path);
                continue;
            }
        };
        if !is_our_record(&path, &record) {
            report.refused.push(path);
            continue;
        }
        let process = match read_identity(record.process.pid) {
            Ok(None) => {
                remove_record(&path)?;
                report.removed += 1;
                continue;
            }
            Ok(Some(process)) => process,
            Err(_) => {
                report.refused.push(path);
                continue;
            }
        };
        if process != record.process {
            report.refused.push(path);
            continue;
        }
        match read_identity(record.owner.pid) {
            Ok(Some(owner)) if owner.start == record.owner.start => continue,
            Err(_) => {
                report.refused.push(path);
                continue;
            }
            _ => {}
        }
        if terminate(&record, || Ok(())).is_err() {
            report.refused.push(path);
            continue;
        }
        remove_record(&path)?;
        report.reaped += 1;
    }
    Ok(report)
}

#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
mod tests;
