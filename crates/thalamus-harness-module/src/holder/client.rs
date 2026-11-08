//! The module's side of a holder: launching one, and speaking its control protocol.

use super::overrides;
use super::process::{HolderSpec, Ready, Release};
use super::protocol::{self, ExitNotice, FromHolder, ToHolder, HOLDER_PROTOCOL};
use super::record::{
    self, Absence, HolderEntry, HolderRecord, PiEntry, PluginEntry, RECORD_VERSION,
};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::io::{self, BufRead, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;
use thalamus_harness::process_identity::{current_uid, read_identity};
use tokio::io::BufReader;

/// How long a new holder may take to announce its control listener.
pub const READY_WITHIN: Duration = Duration::from_secs(10);

/// What to launch under a holder.
#[derive(Clone, Debug, Default)]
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
    pub plugin: PluginEntry,
    pub pi: Option<PiEntry>,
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
    pub child: std::process::Child,
}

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
) -> Result<HolderLaunch, LaunchError> {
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
        let mut options = std::fs::OpenOptions::new();
        options.create(true).append(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        options.open(record::holder_log_path(&dir, &spec.host_id))?
    };
    // The holder stays in the module's process group (no setsid), and its stdio is its own:
    // the release channel, the announcement pipe and its log, never the module's stdout or
    // stderr.
    let mut child = std::process::Command::new(holder_exe)
        .arg(super::HOLDER_ARGUMENT)
        .arg(crate::supervisor_build_identity())
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(log)
        .spawn()?;
    let launched = (|| -> Result<HolderRecord, LaunchError> {
        let holder_spec = HolderSpec {
            host_id: spec.host_id.clone(),
            dir: dir.clone(),
            kind: spec.kind.clone(),
            program: spec.program.clone(),
            args: spec.args.clone(),
            env: spec.env.clone(),
            env_clear: spec.env_clear,
            cwd: spec.cwd.clone(),
        };
        let mut stdin = child
            .stdin
            .take()
            .ok_or_else(|| io::Error::other("the holder's stdin isn't piped"))?;
        writeln!(stdin, "{}", serde_json::to_string(&holder_spec)?)?;
        stdin.flush()?;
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
        let identity = read_identity(child.id())
            .map_err(io::Error::other)?
            .ok_or_else(|| io::Error::other("the holder exited before its record"))?;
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
        Ok(record) => Ok(HolderLaunch { dir, record, child }),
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
}

impl std::fmt::Display for ClientError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(error) => write!(f, "{error}"),
            Self::Refused { code, message } => write!(f, "refused {code}: {message}"),
            Self::Unexpected(what) => write!(f, "unexpected answer: {what}"),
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
#[derive(Clone, Debug)]
pub struct Credentials {
    pub endpoint: String,
    pub secret: String,
}

impl Credentials {
    /// The credentials `record` names, with the secret read from the holders folder `dir`.
    pub fn of(dir: &Path, record: &HolderRecord) -> io::Result<Self> {
        Ok(Self {
            endpoint: record.control_endpoint.clone(),
            secret: super::secret::read(&record::secret_path(dir, &record.host_id))?,
        })
    }
}

type Reader = BufReader<tokio::net::tcp::OwnedReadHalf>;
type Writer = tokio::net::tcp::OwnedWriteHalf;

/// Connect, read the challenge, and answer: the protocol this build chose and the proof.
async fn open(credentials: &Credentials) -> Result<(Reader, Writer, String, String), ClientError> {
    let stream = tokio::net::TcpStream::connect(&credentials.endpoint).await?;
    let (read, write) = stream.into_split();
    let mut reader = BufReader::new(read);
    let Some(FromHolder::Challenge {
        nonce, protocols, ..
    }) = protocol::receive(&mut reader).await?
    else {
        return Err(ClientError::Unexpected("no challenge".into()));
    };
    let chosen = super::HOLDER_PROTOCOLS
        .iter()
        .find(|ours| protocols.iter().any(|theirs| theirs == *ours))
        .ok_or_else(|| ClientError::Refused {
            code: protocol::code::PROTOCOL_UNSUPPORTED.into(),
            message: format!("the holder serves {protocols:?}"),
        })?;
    let proof = super::secret::proof(&credentials.secret, &nonce);
    Ok((reader, write, (*chosen).to_owned(), proof))
}

async fn expect(reader: &mut Reader) -> Result<FromHolder, ClientError> {
    match protocol::receive(reader).await? {
        Some(FromHolder::Refused { code, message }) => Err(ClientError::Refused { code, message }),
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
}

/// The holder's record and whether its host lives. Needs the secret, changes nothing.
pub async fn describe(credentials: &Credentials) -> Result<Description, ClientError> {
    let (mut reader, mut writer, protocol, proof) = open(credentials).await?;
    protocol::send(&mut writer, &ToHolder::Describe { protocol, proof }).await?;
    match expect(&mut reader).await? {
        FromHolder::Described {
            protocol,
            record,
            host_alive,
            exit,
        } => Ok(Description {
            protocol,
            record: *record,
            host_alive,
            exit,
        }),
        other => Err(ClientError::Unexpected(format!("{other:?}"))),
    }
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
    match expect(&mut reader).await? {
        FromHolder::Reply { result, .. } => Ok(result),
        other => Err(ClientError::Unexpected(format!("{other:?}"))),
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
    next_id: u64,
}

/// Attach as `instance` at `generation`.
pub async fn hello(
    credentials: &Credentials,
    instance: &str,
    generation: u64,
) -> Result<Attachment, ClientError> {
    let (mut reader, mut writer, protocol, proof) = open(credentials).await?;
    protocol::send(
        &mut writer,
        &ToHolder::Hello {
            protocol,
            proof,
            instance: instance.into(),
            generation,
        },
    )
    .await?;
    match expect(&mut reader).await? {
        FromHolder::Welcome {
            protocol,
            generation,
            record,
            exit,
        } => Ok(Attachment {
            reader,
            writer,
            protocol,
            generation,
            record: *record,
            exit,
            next_id: 1,
        }),
        other => Err(ClientError::Unexpected(format!("{other:?}"))),
    }
}

impl Attachment {
    /// Ask the holder to stop its host, fenced at this attachment's generation. The holder
    /// answers at once; the host's end follows as an `exit` notice ([`Self::next`]).
    pub async fn stop(&mut self, reason: &str) -> Result<serde_json::Value, ClientError> {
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
        loop {
            match expect(&mut self.reader).await? {
                FromHolder::Reply {
                    id: answered,
                    result,
                } if answered == id => return Ok(result),
                FromHolder::Exit(notice) => self.exit = Some(notice),
                other => return Err(ClientError::Unexpected(format!("{other:?}"))),
            }
        }
    }

    /// The holder's next message: an `exit` notice, or `revoked`. `None` once the holder
    /// closed the connection.
    pub async fn next(&mut self) -> Result<Option<FromHolder>, ClientError> {
        if let Some(notice) = self.exit.take() {
            return Ok(Some(FromHolder::Exit(notice)));
        }
        Ok(protocol::receive(&mut self.reader).await?)
    }
}
