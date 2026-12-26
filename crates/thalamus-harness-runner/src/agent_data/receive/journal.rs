use super::{
    digest_mismatch, failed, host::Connected, spool, stage, unavailable, ErrorBody, Host, Kind,
    Pending,
};
use crate::{agent_data::bounded, private_fs};
use serde_json::{value::RawValue, Value};
use std::{
    fs,
    io::{self, BufRead, BufReader, Read, Seek, Write},
    path::{Path, PathBuf},
    sync::Arc,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct PiHeaderLengths {
    source_bytes: usize,
    receiver_bytes: usize,
}

impl PiHeaderLengths {
    pub(super) fn unchanged(bytes: usize) -> Self {
        Self {
            source_bytes: bytes,
            receiver_bytes: bytes,
        }
    }
}

pub struct PiHeaderEdit {
    pub lengths: PiHeaderLengths,
    cwd: std::ops::Range<usize>,
    replacement: Option<String>,
}

impl PiHeaderEdit {
    pub fn apply(self, header: &mut Vec<u8>) {
        if let Some(replacement) = self.replacement {
            header.splice(self.cwd, replacement.into_bytes());
        }
    }
}

pub(super) fn pi_lengths(file: &spool::File, folder: &str) -> Result<PiHeaderLengths, ErrorBody> {
    let mut line = Vec::new();
    bounded::line(
        &mut BufReader::new(file.open().map_err(io_error)?),
        &mut line,
    )
    .map_err(line_error)?;
    Ok(pi_header(&line, folder)?.lengths)
}

pub(super) fn rewrite_pi(
    file: &spool::File,
    folder: &str,
    expected: Option<PiHeaderLengths>,
) -> Result<Option<spool::File>, ErrorBody> {
    let mut reader = BufReader::new(file.open().map_err(io_error)?);
    let mut header = Vec::new();
    bounded::line(&mut reader, &mut header).map_err(line_error)?;
    let edit = pi_header(&header, folder)?;
    if expected.is_some_and(|expected| expected != edit.lengths) {
        return Err(digest_mismatch(
            "staging_identity_mismatch",
            "the staged Pi header lengths differ from the recorded cut",
        ));
    }
    if edit.replacement.is_none() {
        return Ok(None);
    }
    edit.apply(&mut header);
    let mut out = spool::Writer::create(file.path().parent().expect("staging folder"))?;
    out.write_all(&header).map_err(io_error)?;
    io::copy(&mut reader, &mut out).map_err(io_error)?;
    Ok(Some(out.finish()?))
}

pub fn pi_header(bytes: &[u8], folder: &str) -> Result<PiHeaderEdit, ErrorBody> {
    #[derive(serde::Deserialize)]
    struct Header<'a> {
        #[serde(rename = "type")]
        kind: &'a str,
        version: u64,
        #[serde(borrow)]
        cwd: &'a RawValue,
    }
    let bad = || {
        failed(
            "invalid_pi_move_header",
            "a Pi move requires a complete v3 session header with a working folder",
        )
    };
    let newline = bytes
        .iter()
        .position(|byte| *byte == b'\n')
        .ok_or_else(bad)?;
    let line = &bytes[..newline];
    let header: Header<'_> = serde_json::from_slice(line).map_err(|_| bad())?;
    if header.kind != "session" || header.version != 3 {
        return Err(bad());
    }
    let raw = header.cwd.get();
    let old: String = serde_json::from_str(raw).map_err(|_| bad())?;
    // RawValue borrows the exact JSON value in the input. Do not serialize the rest of
    // the header: Pi needs only its working folder changed, not the other bytes.
    let start = (raw.as_ptr() as usize)
        .checked_sub(line.as_ptr() as usize)
        .ok_or_else(bad)?;
    let cwd = start..start + raw.len();
    if line.get(cwd.clone()) != Some(raw.as_bytes()) {
        return Err(bad());
    }
    let replacement =
        (old != folder).then(|| serde_json::to_string(folder).expect("a path string encodes"));
    let source_bytes = newline + 1;
    let receiver_bytes =
        source_bytes - raw.len() + replacement.as_ref().map_or(raw.len(), String::len);
    stage::check_size((receiver_bytes - 1) as u64)?;
    Ok(PiHeaderEdit {
        lengths: PiHeaderLengths {
            source_bytes,
            receiver_bytes,
        },
        cwd,
        replacement,
    })
}

pub(in crate::agent_data) fn latest_claude_version(
    reader: impl BufRead,
    native: &str,
) -> io::Result<Option<String>> {
    #[derive(serde::Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Evidence {
        session_id: String,
        version: String,
    }
    let mut newest = None;
    let mut reader = reader;
    let mut line = Vec::new();
    loop {
        if bounded::line(&mut reader, &mut line)? == 0 || !line.ends_with(b"\n") {
            break;
        }
        if let Ok(row) = serde_json::from_slice::<Evidence>(&line) {
            if row.session_id == native {
                newest = Some(row.version);
            }
        }
    }
    Ok(newest)
}

/// A host whose sessions live in journal files (Pi and Claude Code), as the move receiver
/// asks it: where it keeps moved-in sessions, which version it runs, where a moved-in
/// session's journal goes, and whether a written journal is the cut's. The module
/// implements it for its Pi supervisor and its Claude Code host.
#[async_trait::async_trait]
pub trait JournalHost: Send + Sync {
    /// The folder the host keeps moved-in sessions under.
    fn data_root(&self) -> &Path;

    /// The host version moves are written and read in; `Err` names why it can't be read.
    async fn move_version(&self) -> Result<String, crate::runner::program_refusal::NoProgram>;

    /// The journal file of session `key` (native id `native`, project folder `project`)
    /// under `root`, the canonical data root. `stored` is the holder and session directory
    /// a pending move already chose, when it chose one.
    fn target(
        &self,
        root: &Path,
        key: &str,
        native: &str,
        project: &Path,
        stored: Option<&crate::runner::host::PrivateHostPaths>,
    ) -> Result<PathBuf, ErrorBody>;

    /// The holder and session directory a newly moved-in session `key` gets.
    fn pi_paths(&self, key: &str) -> Result<crate::runner::host::PrivateHostPaths, ErrorBody>;

    /// Publish at least `bytes` of imported history for the existing journal's billing root.
    fn advance_return_billing_cut(
        &self,
        journal: &Path,
        key: &str,
        native: &str,
        bytes: u64,
    ) -> Result<(), String>;

    /// Whether the journal at `path`, open as `file` and already checked against the cut's
    /// bytes, holds native session `native` and the cut's newest indexed entry `newest`.
    /// `staging` is the folder the cut was staged in. A journal naming another session is
    /// an `Err`; one without the newest entry is `Ok(false)`.
    fn verify(
        &self,
        path: &Path,
        file: fs::File,
        staging: &Path,
        native: &str,
        newest: Option<&str>,
    ) -> Result<bool, ErrorBody>;
}

pub enum FileHost {
    #[cfg(any(unix, windows))]
    Pi(Arc<dyn JournalHost>),
    ClaudeCode(Arc<dyn JournalHost>),
    /// A host with a data root and a version but no journal layout, for tests that only
    /// ask which formats the receiver declares.
    #[cfg(any(test, feature = "test-seams"))]
    Fixture {
        kind: Kind,
        root: PathBuf,
        version: String,
    },
}

pub struct FileConnection {
    kind: Kind,
    root: PathBuf,
    pub(super) version: String,
    /// The host that lays out and verifies this connection's journals; `None` for a
    /// fixture.
    host: Option<Arc<dyn JournalHost>>,
}

#[async_trait::async_trait]
impl Host for FileHost {
    async fn connect(&self) -> Result<Connected, ErrorBody> {
        let (kind, root, host) = match self {
            #[cfg(any(unix, windows))]
            Self::Pi(host) => (Kind::Pi, host.data_root(), Some(host.clone())),
            Self::ClaudeCode(host) => (Kind::ClaudeCode, host.data_root(), Some(host.clone())),
            #[cfg(any(test, feature = "test-seams"))]
            Self::Fixture { kind, root, .. } => (*kind, root.as_path(), None),
        };
        let version = self.version().await?;
        let root = root.canonicalize().map_err(io_error)?;
        Ok(Connected::File(FileConnection {
            kind,
            root,
            version,
            host,
        }))
    }
}

impl FileHost {
    pub(super) async fn version(&self) -> Result<String, ErrorBody> {
        use crate::runner::program_refusal::NoProgram;
        let (kind, result) = match self {
            #[cfg(any(unix, windows))]
            Self::Pi(host) => (Kind::Pi, host.move_version().await),
            Self::ClaudeCode(host) => (Kind::ClaudeCode, host.move_version().await),
            #[cfg(any(test, feature = "test-seams"))]
            Self::Fixture { kind, version, .. } => (*kind, Ok(version.clone())),
        };
        result.map_err(|why| {
            let message = why.refusal(kind.harness()).message;
            match why {
                NoProgram::NoAnswer(_) => super::unavailable(message),
                _ => failed("receiver_host_version_unreadable", message),
            }
        })
    }

    #[cfg(any(unix, windows))]
    pub(super) fn pi_paths(
        &self,
        key: &str,
    ) -> Result<crate::runner::host::PrivateHostPaths, ErrorBody> {
        match self {
            Self::Pi(host) => host.pi_paths(key),
            #[cfg(any(test, feature = "test-seams"))]
            Self::Fixture { .. } => unreachable!("a fixture file host has no journal layout"),
            Self::ClaudeCode(_) => unreachable!("Pi paths requested from Claude Code"),
        }
    }

    #[cfg(not(any(unix, windows)))]
    pub(super) fn pi_paths(
        &self,
        _key: &str,
    ) -> Result<crate::runner::host::PrivateHostPaths, ErrorBody> {
        Err(failed(
            "receiver_harness_missing",
            "the receiver cannot start Pi heads",
        ))
    }
}

impl FileConnection {
    pub(super) fn target(&self, key: &str, pending: &Pending) -> Result<PathBuf, ErrorBody> {
        match self.kind {
            #[cfg(not(any(unix, windows)))]
            Kind::Pi => {
                let _ = key;
                Err(failed(
                    "receiver_harness_missing",
                    "the receiver cannot start Pi heads",
                ))
            }
            Kind::OpenCode | Kind::Antigravity => {
                unreachable!("{} does not have a session journal file", self.kind.name())
            }
            _ => self.host().target(
                &self.root,
                key,
                &pending.native,
                Path::new(&pending.folder.path),
                pending.pi_paths.as_ref(),
            ),
        }
    }

    /// The host that lays out and verifies this connection's journals.
    pub(super) fn host(&self) -> &Arc<dyn JournalHost> {
        self.host
            .as_ref()
            .expect("a fixture file host has no journal layout")
    }
}

pub(crate) fn present(path: &Path) -> Result<bool, ErrorBody> {
    // Inspect ancestors as well: a redirect at a private journal directory must
    // not make an unrelated file the activation target.
    for parent in path.ancestors().skip(1) {
        match fs::symlink_metadata(parent) {
            Ok(meta) if !private_fs::directory(&meta) => return Err(occupied()),
            Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(io_error(error)),
            _ => {}
        }
    }
    match fs::symlink_metadata(path) {
        Ok(meta) if private_fs::regular(&meta) => Ok(true),
        Ok(_) => Err(occupied()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(io_error(error)),
    }
}

/// Where `host` keeps the journal of a chat whose record came back from a backup without the
/// journal. The record's `file` stays when it already lies in the host's data root and the
/// chat's folder is still `recorded`: a chat that came back on its own computer changes
/// nothing. Otherwise the chat goes where a move would put it, which must be free, or hold the
/// chat already.
pub fn returned(
    host: &dyn JournalHost,
    kind: Kind,
    (key, native): (&str, &str),
    file: &Path,
    (recorded, project): (&str, &Path),
) -> Result<PathBuf, ErrorBody> {
    let root = host.data_root().canonicalize().map_err(io_error)?;
    let ours = file.starts_with(host.data_root()) || file.starts_with(&root);
    if ours && Path::new(recorded) == project {
        return Ok(file.to_owned());
    }
    let target = host.target(&root, key, native, project, None)?;
    if target != file && present(&target)? {
        let held = private_fs::open_regular(&target).map_err(io_error)?;
        if !identity_in(kind, held).is_ok_and(|found| found.native == native) {
            return Err(occupied());
        }
    }
    Ok(target)
}

pub fn occupied() -> ErrorBody {
    failed(
        "receiver_journal_path_taken",
        "the receiver's session journal path is occupied",
    )
}

pub fn io_error(error: impl std::fmt::Display) -> ErrorBody {
    unavailable(format!("receiver session journal: {error}"))
}

fn line_error(error: io::Error) -> ErrorBody {
    match error.kind() {
        io::ErrorKind::InvalidData => stage::malformed(error.to_string()),
        _ => io_error(error),
    }
}

pub(super) fn write(path: &Path, expected: &spool::File, replace: bool) -> Result<(), ErrorBody> {
    if present(path)? && !replace {
        return Err(occupied());
    }
    let parents: Vec<_> = path
        .ancestors()
        .skip(1)
        .take_while(|dir| !dir.is_dir())
        .collect();
    for dir in parents.into_iter().rev() {
        stage::mkdir(dir)?;
    }
    let parent = path.parent().expect("journal is in a private directory");
    let mut staged = crate::private_fs::temp_file_in(parent).map_err(io_error)?;
    let mut input = expected.open().map_err(io_error)?;
    check_bytes(&mut input, expected, |bytes| staged.write_all(bytes))?;
    staged.as_file().sync_all().map_err(io_error)?;
    let result = if replace {
        staged.persist(path)
    } else {
        staged.persist_noclobber(path)
    };
    result.map_err(|error| {
        if error.error.kind() == io::ErrorKind::AlreadyExists {
            occupied()
        } else {
            io_error(error)
        }
    })?;
    stage::sync_directory(parent)
}

pub fn native(kind: Kind, file: &spool::File) -> Result<String, ErrorBody> {
    identity(kind, file).map(|found| found.native)
}

pub(super) struct Identity {
    pub native: String,
    pub former_folder: Option<String>,
}

pub(super) fn identity(kind: Kind, file: &spool::File) -> Result<Identity, ErrorBody> {
    identity_in(kind, file.open().map_err(io_error)?)
}

fn identity_in(kind: Kind, journal: impl Read) -> Result<Identity, ErrorBody> {
    let mut reader = BufReader::new(journal);
    let bad = |message| failed("invalid_cut_stream", message);
    let mut line = Vec::new();
    let mut id = None;
    let mut former_folder = None;
    while bounded::line(&mut reader, &mut line).map_err(line_error)? != 0 {
        if let Ok(row) = serde_json::from_slice::<Value>(&line) {
            match kind {
                Kind::Pi => {
                    id = (row["type"] == "session")
                        .then(|| row["id"].as_str().map(str::to_owned))
                        .flatten();
                    former_folder = row["cwd"].as_str().map(str::to_owned);
                    break;
                }
                Kind::ClaudeCode => {
                    if let Some(uuid) = row["sessionId"]
                        .as_str()
                        .and_then(|id| uuid::Uuid::parse_str(id).ok())
                    {
                        id = Some(uuid.to_string());
                    }
                }
                Kind::OpenCode | Kind::Antigravity => {
                    unreachable!("{} does not have a session journal file", kind.name())
                }
            }
        }
    }
    id.filter(|id| !id.is_empty())
        .map(|native| Identity {
            native,
            former_folder,
        })
        .ok_or_else(|| bad("the cut's journal has no native session id"))
}

fn check_bytes(
    mut file: impl Read,
    expected: &spool::File,
    mut copy: impl FnMut(&[u8]) -> io::Result<()>,
) -> Result<(), ErrorBody> {
    let mismatch = |reason| digest_mismatch("native_digest_mismatch", reason);
    let mut hash = crate::agent_streams::hash::State::default();
    let mut buffer = vec![0; 64 * 1024];
    let mut left = expected.len();
    loop {
        let len = file.read(&mut buffer).map_err(io_error)?;
        if len == 0 {
            break;
        }
        left = left
            .checked_sub(len as u64)
            .ok_or_else(|| mismatch("the imported journal differs from the cut"))?;
        hash.update(&buffer[..len]);
        copy(&buffer[..len]).map_err(io_error)?;
    }
    if left != 0 || hash.hex() != expected.hash.hex() {
        return Err(mismatch("the imported journal differs from the cut"));
    }
    Ok(())
}

pub(super) fn verify(
    path: &Path,
    expected: &spool::File,
    host: &dyn JournalHost,
    native: &str,
    newest: Option<&str>,
) -> Result<(), ErrorBody> {
    let mismatch = |reason| digest_mismatch("native_digest_mismatch", reason);
    if !present(path)? {
        return Err(mismatch("the imported journal was not found"));
    }
    let mut file = private_fs::open_regular(path).map_err(io_error)?;
    check_bytes(&mut file, expected, |_| Ok(()))?;
    file.rewind().map_err(io_error)?;
    let staging = expected.path().parent().expect("staging folder");
    if !host.verify(path, file, staging, native, newest)? {
        return Err(mismatch(
            "the journal does not hold the cut's newest indexed entry",
        ));
    }
    Ok(())
}
