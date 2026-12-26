//! The module's side of a holder: launching one, and speaking its control protocol.

use super::overrides;
use super::process::{HolderSpec, Ready, Release};
use super::protocol::{self, ExitNotice, FromHolder, OpRecord, ToHolder, HOLDER_PROTOCOL};
use super::record::{
    self, Absence, HolderEntry, HolderRecord, PiEntry, PluginEntry, RECORD_VERSION,
};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, VecDeque};
use std::io::{self, BufRead, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;
use thalamus_harness::process_identity::current_uid;
use thalamus_harness::process_identity::read_identity;
use tokio::io::BufReader;

/// How long a new holder may take to announce its control listener.
pub(crate) const READY_WITHIN: Duration = Duration::from_secs(10);

/// What to launch under a holder.
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct LaunchSpec {
    /// Names the host's files in the holders folder; [`record::valid_host_id`].
    pub host_id: String,
    pub kind: String,
    pub program: PathBuf,
    pub args: Vec<String>,
    pub env: BTreeMap<String, String>,
    pub env_clear: bool,
    pub cwd: Option<PathBuf>,
    pub launch_digest: String,
    /// The algorithm that computed `launch_digest` and the plugin's digest.
    #[serde(default)]
    pub digest_algorithm: Option<String>,
    pub plugin: PluginEntry,
    pub pi: Option<PiEntry>,
    /// Where the host's plugin finds the holder's plugin listener, for a host with a plugin.
    #[serde(default)]
    pub plugin_link: Option<super::plugin::PluginLink>,
    /// How the holder reaches the host's own control listener, for a host with one.
    #[serde(default)]
    pub control: Option<super::host_calls::ControlSpec>,
    /// The host's record in its launcher's own inventory, for a launcher that keeps one.
    #[serde(default)]
    pub inventory: Option<super::process::InventorySpec>,
    /// The host speaks line records on its stdin and stdout, which the holder keeps.
    #[serde(default)]
    pub rpc: bool,
    /// Allow this long after SIGTERM before asking the keeper to force a stop. Not for RPC hosts.
    #[serde(default)]
    pub term_grace: Option<std::time::Duration>,
    /// Where the host's stderr goes, capped, instead of the holder's host log.
    #[serde(default)]
    pub stderr: Option<super::process::StderrLog>,
}

#[derive(Debug)]
pub enum LaunchError {
    /// A record for this host id names a process not proven gone: a holder, keeper or host
    /// of it may still run, so no second one starts.
    Held(Vec<&'static str>),
    Io(io::Error),
}

impl std::fmt::Display for LaunchError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Held(roles) => write!(
                f,
                "the host's earlier {} isn't proven gone",
                roles.join(", ")
            ),
            Self::Io(error) => write!(f, "{error}"),
        }
    }
}

impl std::error::Error for LaunchError {}

impl From<io::Error> for LaunchError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<serde_json::Error> for LaunchError {
    fn from(error: serde_json::Error) -> Self {
        Self::Io(error.into())
    }
}

/// A released holder.
#[derive(Debug)]
pub struct HolderLaunch {
    pub dir: PathBuf,
    /// The first record, as the module wrote it.
    pub record: HolderRecord,
    /// The holder: this module's child, so the caller reaps it.
    pub child: HolderChild,
    pub credentials: Credentials,
}

#[cfg(unix)]
pub type HolderChild = std::process::Child;
#[cfg(windows)]
pub type HolderChild = thalamus_harness::process_identity::WindowsHelperChild;

/// `sha256:<hex>` of the file at `path`, computed once per path.
fn file_digest(path: &Path) -> io::Result<String> {
    static DIGESTS: std::sync::Mutex<BTreeMap<PathBuf, String>> =
        std::sync::Mutex::new(BTreeMap::new());
    if let Some(found) = DIGESTS.lock().unwrap_or_else(|p| p.into_inner()).get(path) {
        return Ok(found.clone());
    }
    let mut file = std::fs::File::open(path)?;
    let mut hasher = Sha256::new();
    io::copy(&mut file, &mut hasher)?;
    let digest = format!(
        "sha256:{}",
        hasher
            .finalize()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>()
    );
    DIGESTS
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .insert(path.to_owned(), digest.clone());
    Ok(digest)
}

/// The executable file a holder launched from `holder_exe` runs: on Linux `/proc/self/exe`
/// resolves to this module's own file.
fn pin_of(holder_exe: &Path) -> PathBuf {
    std::fs::read_link(holder_exe).unwrap_or_else(|_| holder_exe.to_owned())
}

/// Launch `spec`'s host under a new holder: spawn the holder from `holder_exe` (this module's
/// image), wait for its control listener, capture its identity, write the first record and
/// release it. The holder then launches the keeper and the host on its own. Refused while an
/// earlier record for the host id names a process not proven gone.
pub fn launch(
    data: &Path,
    holder_exe: &Path,
    spec: &LaunchSpec,
    secret: &str,
    build_identity: &str,
    relay_provisioned: bool,
    unit_test: bool,
) -> Result<HolderLaunch, LaunchError> {
    super::secret::validate(secret.as_bytes())?;
    if spec.rpc && spec.term_grace.is_some() {
        return Err(io::Error::other("rpc and term_grace cannot be set together").into());
    }
    if !record::valid_host_id(&spec.host_id) {
        return Err(io::Error::other(format!("invalid host id {:?}", spec.host_id)).into());
    }
    let dir = super::holders_dir(data);
    record::private_dir(&dir)?;
    let path = record::record_path(&dir, &spec.host_id);
    if let Some(earlier) = record::read_record(&path)? {
        if let Absence::NotProven(roles) = record::absence(&earlier) {
            return Err(LaunchError::Held(roles));
        }
    }
    let log = {
        let path = record::holder_log_path(&dir, &spec.host_id);
        let (log, kept) = record::open_launch_log(&path)?;
        if let Some(error) = kept {
            tracing::warn!(target: "holder", path = %path.display(), %error,
                "the previous launch's holder log couldn't be kept aside; appending to it");
        }
        log
    };
    // The holder stays in the module's process group (no setsid), and its stdio is its own:
    // the release channel, the announcement pipe and its log, never the module's stdout or
    // stderr.
    let mut command = std::process::Command::new(holder_exe);
    super::isolate_environment(&mut command);
    command.arg(super::HOLDER_ARGUMENT).arg(build_identity);
    #[cfg(unix)]
    command
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(log);
    // A unit test's holders stop their hosts a minute after their test lets go of them,
    // so a test that fails leaves no host running for the orphan bound's quarter hour.
    // Only builds that read the override set it, so a release binary never contains the
    // variable's name (scripts/test-only-markers.txt lists it).
    #[cfg(any(debug_assertions, feature = "test-support"))]
    if unit_test && std::env::var_os(super::overrides::VARIABLE).is_none() {
        command.env(super::overrides::VARIABLE, r#"{"orphan_ms":60000}"#);
    }
    #[cfg(not(any(debug_assertions, feature = "test-support")))]
    let _ = unit_test;
    #[cfg(unix)]
    let mut child = command.spawn()?;
    #[cfg(windows)]
    let (mut child, (stdin, stdout)) = super::windows::spawn_helper(&command, &log, &[])?;
    let launched = (|| -> Result<HolderRecord, LaunchError> {
        let holder_spec = HolderSpec {
            control_secret: secret.to_owned(),
            host_id: spec.host_id.clone(),
            dir: dir.clone(),
            kind: spec.kind.clone(),
            program: spec.program.clone(),
            args: spec.args.clone(),
            env: spec.env.clone(),
            env_clear: spec.env_clear,
            cwd: spec.cwd.clone(),
            plugin_link: spec.plugin_link.clone(),
            control: spec.control.clone(),
            inventory: spec.inventory.clone(),
            rpc: spec.rpc,
            term_grace: spec.term_grace,
            managed_head: spec.pi.as_ref().map(|pi| pi.head.clone()),
            stderr: spec.stderr.clone(),
        };
        #[cfg(unix)]
        let mut stdin = child
            .stdin
            .take()
            .ok_or_else(|| io::Error::other("the holder's stdin isn't piped"))?;
        #[cfg(windows)]
        let mut stdin = stdin;
        writeln!(stdin, "{}", serde_json::to_string(&holder_spec)?)?;
        stdin.flush()?;
        #[cfg(unix)]
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| io::Error::other("the holder's stdout isn't piped"))?;
        let (sender, receiver) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let mut line = String::new();
            let read = io::BufReader::new(stdout).read_line(&mut line);
            let _ = sender.send(read.map(|_| line));
        });
        let line = receiver
            .recv_timeout(READY_WITHIN)
            .map_err(|_| io::Error::other("the holder never announced its listener"))??;
        let ready: Ready = serde_json::from_str(&line)
            .map_err(|error| io::Error::other(format!("the holder's announcement: {error}")))?;
        // The holder is this module's unreaped child, so its pid names it.
        #[cfg(unix)]
        let identity = read_identity(child.id())
            .map_err(io::Error::other)?
            .ok_or_else(|| io::Error::other("the holder exited before its record"))?;
        #[cfg(windows)]
        let identity = child.identity().map_err(io::Error::other)?;
        if identity.uid != current_uid().map_err(io::Error::other)? {
            return Err(io::Error::other("the holder belongs to another user").into());
        }
        overrides::pause("module:after_spawn");
        let first = HolderRecord {
            version: RECORD_VERSION,
            host_id: spec.host_id.clone(),
            holder: HolderEntry {
                identity,
                exe_digest: file_digest(holder_exe)?,
                protocol: HOLDER_PROTOCOL.into(),
            },
            keeper: None,
            host: None,
            control_endpoint: ready.control_endpoint,
            launch_digest: spec.launch_digest.clone(),
            digest_algorithm: spec.digest_algorithm.clone(),
            relay_provisioned,
            plugin: spec.plugin.clone(),
            highest_generation: 0,
            instance: None,
            pi: spec.pi.clone(),
            pin: pin_of(holder_exe),
            stopped: false,
            exit_reason: None,
            exit_status: None,
        };
        record::write_record(&path, &first)?;
        overrides::pause("module:after_record");
        writeln!(
            stdin,
            "{}",
            serde_json::to_string(&Release { release: true })?
        )?;
        stdin.flush()?;
        Ok(first)
    })();
    match launched {
        Ok(record) => {
            let credentials = Credentials::of(Some(secret.as_bytes()), &record)?;
            Ok(HolderLaunch {
                dir,
                record,
                child,
                credentials,
            })
        }
        Err(error) => {
            // Never released, so it launched nothing; it is still our unreaped child.
            let _ = child.kill();
            let _ = child.wait();
            Err(error)
        }
    }
}

#[derive(Debug)]
pub enum ClientError {
    Io(io::Error),
    /// The holder refused, with its code.
    Refused {
        code: String,
        message: String,
    },
    /// The holder answered something this build didn't expect.
    Unexpected(String),
    /// The holder speaks or runs something this build can't serve
    /// ([`AttachPolicy`]), so this instance didn't attach.
    Skew(String),
}

impl std::fmt::Display for ClientError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(error) => write!(f, "{error}"),
            Self::Refused { code, message } => write!(f, "refused {code}: {message}"),
            Self::Unexpected(what) => write!(f, "unexpected answer: {what}"),
            Self::Skew(what) => write!(f, "this build can't serve the host: {what}"),
        }
    }
}

impl std::error::Error for ClientError {}

impl From<io::Error> for ClientError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

/// What a module needs to speak to a holder: its control endpoint and its secret.
#[derive(Clone)]
pub struct Credentials {
    pub endpoint: String,
    pub secret: String,
    recorded: HolderRecord,
}

impl Credentials {
    /// The credentials `record` names, using a value already read from Claustrum.
    pub fn of(secret: Option<&[u8]>, record: &HolderRecord) -> io::Result<Self> {
        Ok(Self {
            endpoint: record.control_endpoint.clone(),
            secret: super::secret::validate(secret.ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    "the holder secret is absent from claustrum",
                )
            })?)?,
            recorded: record.clone(),
        })
    }

    fn check_holder_identity(&self) -> Result<(), ClientError> {
        let identity = &self.recorded.holder.identity;
        match read_identity(identity.pid) {
            Ok(Some(now)) if now == *identity => Ok(()),
            Ok(_) => Err(identity_refusal(
                "holder.identity no longer matches the running process",
            )),
            Err(error) => Err(identity_refusal(format!(
                "holder.identity could not be read: {error}"
            ))),
        }
    }

    fn check_record(&self, found: &HolderRecord) -> Result<(), ClientError> {
        let recorded = &self.recorded;
        for (matches, field) in [
            (found.host_id == recorded.host_id, "host_id"),
            (
                found.control_endpoint == recorded.control_endpoint,
                "control_endpoint",
            ),
            (found.holder == recorded.holder, "holder"),
            (
                recorded
                    .keeper
                    .as_ref()
                    .is_none_or(|keeper| found.keeper.as_ref() == Some(keeper)),
                "keeper",
            ),
            (
                recorded
                    .host
                    .as_ref()
                    .is_none_or(|host| found.host.as_ref() == Some(host)),
                "host",
            ),
        ] {
            if !matches {
                return Err(identity_refusal(format!(
                    "holder record field {field} does not match"
                )));
            }
        }
        self.check_holder_identity()
    }
}

fn identity_refusal(message: impl Into<String>) -> ClientError {
    ClientError::Refused {
        code: protocol::code::HOLDER_IDENTITY.into(),
        message: message.into(),
    }
}

impl std::fmt::Debug for Credentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Credentials")
            .field("endpoint", &self.endpoint)
            .field("secret", &"<redacted>")
            .finish()
    }
}

type Reader = BufReader<tokio::net::tcp::OwnedReadHalf>;
type Writer = tokio::net::tcp::OwnedWriteHalf;

/// Connect using the version in the local record, never one chosen by the peer.
async fn open(credentials: &Credentials) -> Result<(Reader, Writer, String, String), ClientError> {
    let chosen = &credentials.recorded.holder.protocol;
    if credentials.endpoint != credentials.recorded.control_endpoint {
        return Err(identity_refusal(
            "control_endpoint does not match the holder record",
        ));
    }
    if chosen == protocol::LEGACY_HOLDER_PROTOCOL {
        credentials.check_holder_identity()?;
    }
    let stream = tokio::net::TcpStream::connect(&credentials.endpoint).await?;
    protocol::send_lines_at_once(&stream);
    let (read, mut write) = stream.into_split();
    let mut reader = BufReader::new(read);
    let FromHolder::Challenge { nonce, protocols } = expect(&mut reader, credentials).await? else {
        return Err(ClientError::Unexpected("no challenge".into()));
    };
    if !super::HOLDER_PROTOCOLS.contains(&chosen.as_str()) || !protocols.contains(chosen) {
        return Err(ClientError::Refused {
            code: protocol::code::PROTOCOL_UNSUPPORTED.into(),
            message: format!(
                "protocol {chosen} in the holder record is not supported by both peers"
            ),
        });
    }
    if chosen == protocol::LEGACY_HOLDER_PROTOCOL {
        return Ok((
            reader,
            write,
            chosen.clone(),
            super::secret::proof(&credentials.secret, &nonce),
        ));
    }
    if !super::secret::valid_nonce(&nonce) {
        return Err(bad_holder_proof("the challenge nonce is not 32 hex digits"));
    }
    let module_nonce = super::secret::random_hex(16);
    let proof = super::secret::module_proof(&credentials.secret, &nonce, &module_nonce);
    let expected = super::secret::holder_proof(&credentials.secret, &nonce, &module_nonce);
    protocol::send(
        &mut write,
        &ToHolder::Authenticate {
            protocol: chosen.clone(),
            nonce: module_nonce,
            proof,
        },
    )
    .await?;
    match expect(&mut reader, credentials).await? {
        FromHolder::Authenticated { proof } if super::secret::same_secret(&expected, &proof) => {}
        _ => {
            return Err(bad_holder_proof(
                "the holder's proof is missing or does not match",
            ))
        }
    }
    // Version 1 carries its proof in the request. Version 2 already proved this connection.
    Ok((reader, write, chosen.clone(), String::new()))
}

fn bad_holder_proof(message: &str) -> ClientError {
    ClientError::Refused {
        code: protocol::code::BAD_PROOF.into(),
        message: message.into(),
    }
}

async fn expect(reader: &mut Reader, credentials: &Credentials) -> Result<FromHolder, ClientError> {
    let answer = protocol::receive(reader).await?;
    // Version 1 has no holder proof. A process that took a dead holder's port cannot
    // make the original process identity live again, even if it echoes the disk record.
    if credentials.recorded.holder.protocol == protocol::LEGACY_HOLDER_PROTOCOL {
        credentials.check_holder_identity()?;
    }
    match answer {
        Some(FromHolder::Refused { code, message, .. }) => {
            Err(ClientError::Refused { code, message })
        }
        Some(message) => Ok(message),
        None => Err(ClientError::Unexpected(
            "the holder closed the connection".into(),
        )),
    }
}

/// What `describe` answers.
#[derive(Clone, Debug)]
pub struct Description {
    pub protocol: String,
    pub record: HolderRecord,
    pub host_alive: bool,
    pub exit: Option<ExitNotice>,
    /// How many op records the holder holds, of either kind.
    pub op_records: u64,
    /// How many of them are keyed, kept for the holder's life.
    pub kept_ops: u64,
}

/// The holder's record and whether its host lives. Needs the secret, changes nothing.
pub async fn describe(credentials: &Credentials) -> Result<Description, ClientError> {
    let (mut reader, mut writer, protocol, proof) = open(credentials).await?;
    protocol::send(&mut writer, &ToHolder::Describe { protocol, proof }).await?;
    match expect(&mut reader, credentials).await? {
        FromHolder::Described {
            protocol,
            record,
            host_alive,
            exit,
            op_records,
            kept_ops,
        } => {
            credentials.check_record(&record)?;
            Ok(Description {
                protocol,
                record: *record,
                host_alive,
                exit,
                op_records,
                kept_ops,
            })
        }
        other => Err(ClientError::Unexpected(format!("{other:?}"))),
    }
}

/// A read-only grant on the holder's host-call listener, for a reader outside any module
/// instance. The grant lasts while the returned connection stays open; dropping it ends the
/// grant and every read made under it.
pub async fn read_grant(
    credentials: &Credentials,
) -> Result<(super::proxy::ProxyGrant, ReadGrantConnection), ClientError> {
    let (mut reader, mut writer, protocol, proof) = open(credentials).await?;
    protocol::send(&mut writer, &ToHolder::ReadGrant { protocol, proof }).await?;
    match expect(&mut reader, credentials).await? {
        FromHolder::Granted { grant, .. } => Ok((
            grant,
            ReadGrantConnection {
                _reader: reader,
                _writer: writer,
            },
        )),
        other => Err(ClientError::Unexpected(format!("{other:?}"))),
    }
}

/// The connection a read-only grant lasts for.
pub struct ReadGrantConnection {
    _reader: Reader,
    _writer: Writer,
}

/// A fenced stop on a connection of its own, at `generation`.
pub async fn stop_once(
    credentials: &Credentials,
    generation: u64,
    reason: &str,
) -> Result<serde_json::Value, ClientError> {
    let (mut reader, mut writer, protocol, proof) = open(credentials).await?;
    protocol::send(
        &mut writer,
        &ToHolder::Stop {
            protocol: Some(protocol),
            proof: Some(proof),
            id: None,
            reason: reason.into(),
            generation,
        },
    )
    .await?;
    match expect(&mut reader, credentials).await? {
        FromHolder::Reply { result, .. } => Ok(result),
        other => Err(ClientError::Unexpected(format!("{other:?}"))),
    }
}

/// A mutation for [`Attachment::mutate`] and [`mutate_once`].
#[derive(Clone, Debug)]
pub struct Mutation {
    pub op_id: String,
    pub fingerprint: String,
    pub conflict: Option<String>,
    pub method: String,
    pub path: String,
    pub body: Option<serde_json::Value>,
    /// This op id is never sent again, by this instance or a later one, so the holder
    /// drops its record once the op is done. Leave it false for an op a stored intent may
    /// send again: the holder then keeps its record and answers a repeat from it.
    pub once: bool,
    /// What the op is about in the host's own terms, so its outcome can be read from the
    /// host later; the holder stores it and never interprets it.
    pub subject: Option<String>,
}

impl Mutation {
    fn message(self, id: u64, generation: u64, credentials: Option<(String, String)>) -> ToHolder {
        let (protocol, proof) = credentials.unzip();
        ToHolder::Mutate {
            protocol,
            proof,
            id,
            generation,
            op_id: self.op_id,
            fingerprint: self.fingerprint,
            conflict: self.conflict,
            method: self.method,
            path: self.path,
            body: self.body,
            once: self.once,
            subject: self.subject,
        }
    }
}

fn op_record(result: serde_json::Value) -> Result<OpRecord, ClientError> {
    serde_json::from_value(result).map_err(|error| ClientError::Unexpected(error.to_string()))
}

/// A fenced mutation on a connection of its own, at `generation`.
pub async fn mutate_once(
    credentials: &Credentials,
    generation: u64,
    mutation: Mutation,
) -> Result<OpRecord, ClientError> {
    let (mut reader, mut writer, protocol, proof) = open(credentials).await?;
    protocol::send(
        &mut writer,
        &mutation.message(0, generation, Some((protocol, proof))),
    )
    .await?;
    match expect(&mut reader, credentials).await? {
        FromHolder::Reply { result, .. } => op_record(result),
        other => Err(ClientError::Unexpected(format!("{other:?}"))),
    }
}

/// The status and base64 body of a plugin answer, as one `PluginResponse` line carries
/// them. An answer whose line would pass the holder's limit ([`protocol::MAX_LINE`]) is
/// replaced by a refusal: the holder closes the connection on such a line, which drops the
/// module's link to every session, and the plugin, taking the cut as an outage, would ask
/// again and close it again. Refused, the plugin's call fails at once.
fn plugin_answer(status: u16, body: &[u8]) -> (u16, String) {
    use base64::Engine;
    // Room for the rest of the line: the message's fields, headers and quoting.
    const ENVELOPE: usize = 64 << 10;
    let encoded = body.len().div_ceil(3) * 4;
    if encoded + ENVELOPE > protocol::MAX_LINE {
        tracing::warn!(target: "holder", status, bytes = body.len(),
            "a plugin answer is too large for the holder's line; refused instead");
        let refusal = br#"{"error":"answer_too_large"}"#;
        return (
            413,
            base64::engine::general_purpose::STANDARD.encode(refusal),
        );
    }
    (
        status,
        base64::engine::general_purpose::STANDARD.encode(body),
    )
}

/// An answer to plugin request `id`, fenced at `generation`, on a connection of its own.
/// Answers whether the holder took it.
pub async fn plugin_response_once(
    credentials: &Credentials,
    generation: u64,
    id: u64,
    status: u16,
    body: &[u8],
) -> Result<bool, ClientError> {
    let (mut reader, mut writer, protocol, proof) = open(credentials).await?;
    let (status, body) = plugin_answer(status, body);
    protocol::send(
        &mut writer,
        &ToHolder::PluginResponse {
            protocol: Some(protocol),
            proof: Some(proof),
            id,
            generation,
            status,
            headers: vec![("content-type".into(), "application/json".into())],
            body,
        },
    )
    .await?;
    match expect(&mut reader, credentials).await? {
        FromHolder::Reply { result, .. } => Ok(result["taken"].as_bool().unwrap_or(false)),
        other => Err(ClientError::Unexpected(format!("{other:?}"))),
    }
}

impl Attachment {
    /// Whether this end of the connection sends each line when it is written
    /// ([`protocol::send_lines_at_once`]).
    pub fn sends_lines_at_once(&self) -> bool {
        self.writer.as_ref().nodelay().unwrap_or(false)
    }
}

/// An attached module instance's connection to a holder.
pub struct Attachment {
    reader: Reader,
    writer: Writer,
    pub protocol: String,
    pub generation: u64,
    pub record: HolderRecord,
    /// The exit the holder kept while no instance was attached.
    pub exit: Option<ExitNotice>,
    /// Op records not yet done, handed over from earlier instances.
    pub ops: Vec<OpRecord>,
    /// Where this instance makes its host calls, for a host with a control listener.
    pub proxy: Option<super::proxy::ProxyGrant>,
    /// Messages that arrived while a request waited for its answer, for [`Self::next`].
    inbox: VecDeque<FromHolder>,
    next_id: u64,
}

/// Attach as `instance` at `generation`.
pub async fn hello(
    credentials: &Credentials,
    instance: &str,
    generation: u64,
) -> Result<Attachment, ClientError> {
    hello_inner(credentials, instance, generation, None, Purpose::Serve).await
}

/// A module's decision about attaching to a recorded host. The holder client asks the
/// module to remeasure a host when needed and to admit or reject an attachment for serving
/// or replacing it. The module also remembers which records did not answer at startup,
/// handles missing relay credentials, and supplies the routes whose replay needs guarding.
#[async_trait::async_trait]
pub trait AttachPolicy: Sync + Send {
    async fn measured_again(&self, record: &HolderRecord) -> Option<Box<dyn AttachPolicy>>;
    fn admit(&self, record: &HolderRecord, replacing: bool) -> Result<(), String>;
    fn take_silent(&self, record: &HolderRecord) -> bool;
    /// Check whether an attachment can go on with this result of restoring the grant.
    fn check_relay_read(
        &self,
        record: &HolderRecord,
        restored: Result<Option<bool>, String>,
    ) -> Result<(), String>;
    fn execute_routes(&self) -> &'static [&'static str];
}

/// [`hello`], attaching only if this build can serve the host as the holder records it
/// now: the holder offers its record first and changes nothing until this instance
/// confirms. A holder this build can't serve is left as it was, its `highest_generation`
/// included, and the answer is [`ClientError::Skew`].
pub async fn hello_checked(
    credentials: &Credentials,
    instance: &str,
    generation: u64,
    compat: &dyn AttachPolicy,
) -> Result<Attachment, ClientError> {
    hello_inner(
        credentials,
        instance,
        generation,
        Some(compat),
        Purpose::Serve,
    )
    .await
}

/// [`hello_checked`] for a host this build is to replace, attaching only
/// to stop it: this build serves every protocol the host and its holder speak, so it can
/// stop it through its holder, but must not serve the host's plugin. A host this build
/// would adopt or leave is left as it was, as a host it can't serve is.
pub(crate) async fn hello_to_replace(
    credentials: &Credentials,
    instance: &str,
    generation: u64,
    compat: &dyn AttachPolicy,
) -> Result<Attachment, ClientError> {
    hello_inner(
        credentials,
        instance,
        generation,
        Some(compat),
        Purpose::Replace,
    )
    .await
}

/// What an instance attaches to a holder for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Purpose {
    /// To serve its host: the policy must admit the host's record for serving.
    Serve,
    /// Only to stop its host, which this build is to replace.
    Replace,
}

async fn hello_inner(
    credentials: &Credentials,
    instance: &str,
    generation: u64,
    compat: Option<&dyn AttachPolicy>,
    purpose: Purpose,
) -> Result<Attachment, ClientError> {
    let (mut reader, mut writer, protocol, proof) = open(credentials).await?;
    protocol::send(
        &mut writer,
        &ToHolder::Hello {
            protocol,
            proof,
            instance: instance.into(),
            generation,
            confirm: compat.is_some(),
        },
    )
    .await?;
    let mut answer = expect(&mut reader, credentials).await?;
    if let FromHolder::Offered { record, .. } = &answer {
        credentials.check_record(record)?;
    }
    // A host left unadopted because this build's plugin digest couldn't be computed is
    // measured again at each ask; every other host keeps the measurement its start judged.
    let again = match (compat, &answer) {
        (Some(compat), FromHolder::Offered { record, .. } | FromHolder::Welcome { record, .. }) => {
            compat.measured_again(record).await
        }
        _ => None,
    };
    let compat = again.as_deref().or(compat);
    if let (Some(compat), FromHolder::Offered { record, .. }) = (compat, &answer) {
        // Dropping the connection here leaves the holder exactly as it was.
        compat
            .admit(record, purpose == Purpose::Replace)
            .map_err(ClientError::Skew)?;
        protocol::send(&mut writer, &ToHolder::Confirm).await?;
        answer = expect(&mut reader, credentials).await?;
    }
    match answer {
        FromHolder::Welcome {
            protocol,
            generation,
            record,
            exit,
            ops,
            proxy,
        } => {
            credentials.check_record(&record)?;
            // A holder of a build without `offered` attached at once; this instance still
            // won't serve a host it can't, though the holder has recorded its generation.
            if let Some(compat) = compat {
                compat
                    .admit(&record, purpose == Purpose::Replace)
                    .map_err(ClientError::Skew)?;
            }
            Ok(Attachment {
                reader,
                writer,
                protocol,
                generation,
                record: *record,
                exit,
                ops,
                proxy,
                inbox: VecDeque::new(),
                next_id: 1,
            })
        }
        other => Err(ClientError::Unexpected(format!("{other:?}"))),
    }
}

/// The reading half of a split [`Attachment`]: the holder's messages, in order.
pub(crate) struct AttachmentReader {
    reader: Reader,
    inbox: VecDeque<FromHolder>,
    exit: Option<ExitNotice>,
}

impl AttachmentReader {
    /// As [`Attachment::next`]. Not cancel safe: a reader runs it on a task of its own.
    pub async fn next(&mut self) -> Result<Option<FromHolder>, ClientError> {
        if let Some(notice) = self.exit.take() {
            return Ok(Some(FromHolder::Exit(notice)));
        }
        if let Some(message) = self.inbox.pop_front() {
            return Ok(Some(message));
        }
        Ok(protocol::receive(&mut self.reader).await?)
    }
}

/// The writing half of a split [`Attachment`]. Answers to its requests arrive on the
/// reading half as `reply` or `refused` carrying the request's id.
pub(crate) struct AttachmentWriter {
    writer: Writer,
    pub generation: u64,
    next_id: u64,
}

/// Both halves of an attachment over `stream`, without a holder's greeting.
#[cfg(test)]
pub(crate) fn halves_for_test(
    stream: tokio::net::TcpStream,
) -> (AttachmentReader, AttachmentWriter) {
    let (read, writer) = stream.into_split();
    (
        AttachmentReader {
            reader: BufReader::new(read),
            inbox: VecDeque::new(),
            exit: None,
        },
        AttachmentWriter {
            writer,
            generation: 1,
            next_id: 1,
        },
    )
}

impl AttachmentWriter {
    #[cfg(feature = "test-support")]
    pub(crate) async fn read_grant_for_test(&mut self) -> Result<u64, ClientError> {
        let id = self.next_id;
        self.next_id += 1;
        protocol::send(
            &mut self.writer,
            &ToHolder::ReadGrantForTest {
                id,
                generation: self.generation,
            },
        )
        .await?;
        Ok(id)
    }
    #[cfg(all(feature = "test-support", debug_assertions))]
    pub(crate) async fn refuse_prompts_for_test(&mut self) -> Result<u64, ClientError> {
        let id = self.next_id;
        self.next_id += 1;
        protocol::send(
            &mut self.writer,
            &ToHolder::RefusePromptsForTest {
                id,
                generation: self.generation,
            },
        )
        .await?;
        Ok(id)
    }

    #[cfg(feature = "test-support")]
    #[cfg(unix)]
    pub(crate) async fn close_stdin_for_test(&mut self) -> Result<u64, ClientError> {
        let id = self.next_id;
        self.next_id += 1;
        protocol::send(
            &mut self.writer,
            &ToHolder::CloseStdinForTest {
                id,
                generation: self.generation,
            },
        )
        .await?;
        Ok(id)
    }
    /// Ask the holder to stop its host, fenced at this attachment's generation; answers
    /// the request's id.
    pub async fn stop(&mut self, reason: &str) -> Result<u64, ClientError> {
        let id = self.next_id;
        self.next_id += 1;
        protocol::send(
            &mut self.writer,
            &ToHolder::Stop {
                protocol: None,
                proof: None,
                id: Some(id),
                reason: reason.into(),
                generation: self.generation,
            },
        )
        .await?;
        Ok(id)
    }

    /// As [`Attachment::subscribe`].
    pub async fn subscribe(&mut self, from: Option<u64>) -> Result<(), ClientError> {
        Ok(protocol::send(&mut self.writer, &ToHolder::Subscribe { from }).await?)
    }

    /// Send `mutation` at this attachment's generation; answers the request's id, which
    /// its op record comes back under.
    pub async fn mutate(&mut self, mutation: Mutation) -> Result<u64, ClientError> {
        let id = self.next_id;
        self.next_id += 1;
        let message = mutation.message(id, self.generation, None);
        protocol::send(&mut self.writer, &message).await?;
        Ok(id)
    }

    /// Answer plugin request `id` at this attachment's generation.
    pub async fn plugin_response(
        &mut self,
        id: u64,
        status: u16,
        body: &[u8],
    ) -> Result<(), ClientError> {
        let (status, body) = plugin_answer(status, body);
        let message = ToHolder::PluginResponse {
            protocol: None,
            proof: None,
            id,
            generation: self.generation,
            status,
            headers: vec![("content-type".into(), "application/json".into())],
            body,
        };
        Ok(protocol::send(&mut self.writer, &message).await?)
    }

    /// Read an op's record only; never write to the host.
    pub async fn op(&mut self, op_id: &str) -> Result<u64, ClientError> {
        let id = self.next_id;
        self.next_id += 1;
        protocol::send(
            &mut self.writer,
            &ToHolder::Op {
                id,
                op_id: op_id.into(),
            },
        )
        .await?;
        Ok(id)
    }

    /// Settle `unknown` op `op_id` with what the host shows it did, at this attachment's
    /// generation; answers the request's id, which the op's record comes back under.
    pub async fn resolve(
        &mut self,
        op_id: &str,
        outcome: serde_json::Value,
    ) -> Result<u64, ClientError> {
        let id = self.next_id;
        self.next_id += 1;
        let message = ToHolder::Resolve {
            id,
            generation: self.generation,
            op_id: op_id.into(),
            outcome,
        };
        protocol::send(&mut self.writer, &message).await?;
        Ok(id)
    }
}

impl Attachment {
    /// Split into a half that reads the holder's messages and one that writes requests,
    /// so a reader task never has to stop reading to write.
    pub(crate) fn split(self) -> (AttachmentReader, AttachmentWriter) {
        (
            AttachmentReader {
                reader: self.reader,
                inbox: self.inbox,
                exit: self.exit,
            },
            AttachmentWriter {
                writer: self.writer,
                generation: self.generation,
                next_id: self.next_id,
            },
        )
    }

    fn take_id(&mut self) -> u64 {
        let id = self.next_id;
        self.next_id += 1;
        id
    }

    /// Send `message`, carrying request `id`, and wait for its answer. Whatever else arrives
    /// meanwhile waits in the inbox for [`Self::next`].
    async fn request(
        &mut self,
        id: u64,
        message: ToHolder,
    ) -> Result<serde_json::Value, ClientError> {
        protocol::send(&mut self.writer, &message).await?;
        self.answer(id).await
    }

    /// Wait for the answer to request `id`. Whatever else arrives meanwhile waits in the
    /// inbox for [`Self::next`].
    async fn answer(&mut self, id: u64) -> Result<serde_json::Value, ClientError> {
        loop {
            match protocol::receive(&mut self.reader).await? {
                Some(FromHolder::Reply {
                    id: answered,
                    result,
                }) if answered == id => return Ok(result),
                Some(FromHolder::Refused {
                    code,
                    message,
                    id: refused,
                }) if refused.is_none_or(|refused| refused == id) => {
                    return Err(ClientError::Refused { code, message })
                }
                Some(FromHolder::Revoked { generation }) => {
                    self.inbox.push_back(FromHolder::Revoked { generation });
                    return Err(ClientError::Unexpected(format!(
                        "revoked by generation {generation}"
                    )));
                }
                Some(other) => self.inbox.push_back(other),
                None => {
                    return Err(ClientError::Unexpected(
                        "the holder closed the connection".into(),
                    ))
                }
            }
        }
    }

    /// Ask the holder to stop its host, fenced at this attachment's generation. The holder
    /// answers at once; the host's end follows as an `exit` notice ([`Self::next`]).
    pub async fn stop(&mut self, reason: &str) -> Result<serde_json::Value, ClientError> {
        let id = self.take_id();
        let message = ToHolder::Stop {
            protocol: None,
            proof: None,
            id: Some(id),
            reason: reason.into(),
            generation: self.generation,
        };
        self.request(id, message).await
    }

    #[cfg(feature = "test-support")]
    pub async fn read_grant_for_test(&mut self) -> Result<super::proxy::ProxyGrant, ClientError> {
        let id = self.take_id();
        let result = self
            .request(
                id,
                ToHolder::ReadGrantForTest {
                    id,
                    generation: self.generation,
                },
            )
            .await?;
        serde_json::from_value(result)
            .map_err(|_| ClientError::Unexpected("invalid read grant reply".into()))
    }

    /// Take the host's events after position `from` (or from a full catch-up, for none);
    /// they arrive through [`Self::next`].
    pub async fn subscribe(&mut self, from: Option<u64>) -> Result<(), ClientError> {
        Ok(protocol::send(&mut self.writer, &ToHolder::Subscribe { from }).await?)
    }

    /// [`Self::mutate`], with the request's line written in two parts: the first half,
    /// then `between` runs, then the rest. A test uses it to make the holder do something
    /// else while it holds part of a line.
    #[cfg(feature = "test-support")]
    pub async fn mutate_in_two_parts_for_test(
        &mut self,
        mutation: Mutation,
        between: impl std::future::Future<Output = ()>,
    ) -> Result<OpRecord, ClientError> {
        use tokio::io::AsyncWriteExt;
        let id = self.take_id();
        let message = mutation.message(id, self.generation, None);
        let mut line = serde_json::to_vec(&message)
            .map_err(|error| ClientError::Unexpected(error.to_string()))?;
        line.push(b'\n');
        let (first, rest) = line.split_at(line.len() / 2);
        self.writer.write_all(first).await?;
        self.writer.flush().await?;
        between.await;
        self.writer.write_all(rest).await?;
        self.writer.flush().await?;
        op_record(self.answer(id).await?)
    }

    /// A mutation, kept as an op record, at this attachment's generation.
    pub async fn mutate(&mut self, mutation: Mutation) -> Result<OpRecord, ClientError> {
        let id = self.take_id();
        let message = mutation.message(id, self.generation, None);
        op_record(self.request(id, message).await?)
    }

    /// Op `op_id`'s record once it is no longer pending.
    pub async fn op(&mut self, op_id: &str) -> Result<OpRecord, ClientError> {
        let id = self.take_id();
        let message = ToHolder::Op {
            id,
            op_id: op_id.into(),
        };
        op_record(self.request(id, message).await?)
    }

    /// Settle `unknown` op `op_id` with what the host shows it did.
    pub async fn resolve(
        &mut self,
        op_id: &str,
        outcome: serde_json::Value,
    ) -> Result<OpRecord, ClientError> {
        let id = self.take_id();
        let message = ToHolder::Resolve {
            id,
            generation: self.generation,
            op_id: op_id.into(),
            outcome,
        };
        op_record(self.request(id, message).await?)
    }

    /// Answer plugin request `id` at this attachment's generation.
    pub async fn plugin_response(
        &mut self,
        id: u64,
        status: u16,
        body: &[u8],
    ) -> Result<(), ClientError> {
        let (status, body) = plugin_answer(status, body);
        let message = ToHolder::PluginResponse {
            protocol: None,
            proof: None,
            id,
            generation: self.generation,
            status,
            headers: vec![("content-type".into(), "application/json".into())],
            body,
        };
        Ok(protocol::send(&mut self.writer, &message).await?)
    }

    /// The holder's next message: an event, a catch-up, a plugin request, an `exit` notice,
    /// or `revoked`. `None` once the holder closed the connection.
    pub async fn next(&mut self) -> Result<Option<FromHolder>, ClientError> {
        if let Some(notice) = self.exit.take() {
            return Ok(Some(FromHolder::Exit(notice)));
        }
        if let Some(message) = self.inbox.pop_front() {
            return Ok(Some(message));
        }
        Ok(protocol::receive(&mut self.reader).await?)
    }
}

#[cfg(test)]
mod answer_size_tests {
    use super::{plugin_answer, protocol};
    use base64::Engine;

    /// An answer the holder's line can carry goes as it is; one that would pass the
    /// limit is refused, so the holder never closes the module's connection over it.
    #[test]
    fn a_plugin_answer_too_large_for_the_holders_line_is_refused() {
        let (status, body) = plugin_answer(200, b"{\"row_texts\":[]}");
        assert_eq!(status, 200);
        assert_eq!(
            base64::engine::general_purpose::STANDARD
                .decode(body)
                .unwrap(),
            b"{\"row_texts\":[]}"
        );
        let large = vec![b'x'; protocol::MAX_LINE / 4 * 3];
        let (status, body) = plugin_answer(200, &large);
        assert_eq!(status, 413);
        assert_eq!(
            base64::engine::general_purpose::STANDARD
                .decode(body)
                .unwrap(),
            br#"{"error":"answer_too_large"}"#
        );
    }
}
