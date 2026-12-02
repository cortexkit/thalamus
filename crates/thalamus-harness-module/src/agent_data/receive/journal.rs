use super::{
    digest_mismatch, failed, host::Connected, spool, stage, unavailable, ErrorBody, Host, Kind,
    Pending,
};
use crate::claude_code::{journal::Journal, process};
#[cfg(any(unix, windows))]
use crate::pi_hosted::sessions;
use serde_json::{value::RawValue, Value};
use std::{
    fs,
    io::{self, BufRead, BufReader, Read, Write},
    path::{Path, PathBuf},
    sync::Arc,
};

pub(crate) const PI_MOVE_VERSION: &str = "1.7.0";
pub(crate) const CLAUDE_MOVE_VERSION: &str = "2.1.332";

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
pub(super) struct PiHeaderLengths {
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

pub(super) struct PiHeaderEdit {
    pub(super) lengths: PiHeaderLengths,
    cwd: std::ops::Range<usize>,
    replacement: Option<String>,
}

impl PiHeaderEdit {
    pub(super) fn apply(self, header: &mut Vec<u8>) {
        if let Some(replacement) = self.replacement {
            header.splice(self.cwd, replacement.into_bytes());
        }
    }
}

pub(super) fn pi_lengths(file: &spool::File, folder: &str) -> Result<PiHeaderLengths, ErrorBody> {
    let mut line = Vec::new();
    BufReader::new(file.open().map_err(io_error)?)
        .read_until(b'\n', &mut line)
        .map_err(io_error)?;
    Ok(pi_header(&line, folder)?.lengths)
}

pub(super) fn rewrite_pi(
    file: &spool::File,
    folder: &str,
    expected: Option<PiHeaderLengths>,
) -> Result<Option<spool::File>, ErrorBody> {
    let mut reader = BufReader::new(file.open().map_err(io_error)?);
    let mut header = Vec::new();
    reader.read_until(b'\n', &mut header).map_err(io_error)?;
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

pub(super) fn pi_header(bytes: &[u8], folder: &str) -> Result<PiHeaderEdit, ErrorBody> {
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
        line.clear();
        if reader.read_until(b'\n', &mut line)? == 0 || !line.ends_with(b"\n") {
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

pub(crate) enum FileHost {
    #[cfg(any(unix, windows))]
    Pi(Arc<crate::pi_hosted::on_demand::Supervisor>),
    ClaudeCode(Arc<crate::claude_code::host::ClaudeCodeHost>),
    #[cfg(test)]
    Fixture {
        kind: Kind,
        root: PathBuf,
        version: String,
    },
}

pub(crate) struct FileConnection {
    kind: Kind,
    root: PathBuf,
    pub(super) version: String,
}

#[async_trait::async_trait]
impl Host for FileHost {
    async fn connect(&self) -> Result<Connected, ErrorBody> {
        let version_error = |why: String| failed("receiver_host_version_unreadable", why);
        let (kind, root, version) = match self {
            #[cfg(any(unix, windows))]
            Self::Pi(host) => (
                Kind::Pi,
                host.data(),
                host.move_version().await.map_err(version_error)?,
            ),
            Self::ClaudeCode(host) => (
                Kind::ClaudeCode,
                host.move_data(),
                host.move_version().await.map_err(version_error)?,
            ),
            #[cfg(test)]
            Self::Fixture {
                kind,
                root,
                version,
            } => (*kind, root.as_path(), version.clone()),
        };
        let root = root.canonicalize().map_err(io_error)?;
        Ok(Connected::File(FileConnection {
            kind,
            root,
            version,
        }))
    }
}

impl FileHost {
    #[cfg(any(unix, windows))]
    pub(super) fn pi_paths(
        &self,
        key: &str,
    ) -> Result<crate::runner::host::PrivateHostPaths, ErrorBody> {
        let root = match self {
            Self::Pi(host) => host.data(),
            #[cfg(test)]
            Self::Fixture { root, .. } => root,
            Self::ClaudeCode(_) => unreachable!("Pi paths requested from Claude Code"),
        };
        let paths = sessions::plan_paths(root, key).map_err(io_error)?;
        Ok(crate::runner::host::PrivateHostPaths {
            holder_id: paths.host_id,
            session_dir: paths
                .session_file
                .parent()
                .expect("Pi journal is in its session directory")
                .to_owned(),
        })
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
            #[cfg(any(unix, windows))]
            Kind::Pi => {
                if let Some(paths) = &pending.pi_paths {
                    return sessions::stored_paths(&self.root, paths)
                        .map(|paths| paths.session_file)
                        .ok_or_else(occupied);
                }
                Ok(sessions::plan_paths(&self.root, key)
                    .map_err(io_error)?
                    .session_file)
            }
            #[cfg(not(any(unix, windows)))]
            Kind::Pi => {
                let _ = key;
                Err(failed(
                    "receiver_harness_missing",
                    "the receiver cannot start Pi heads",
                ))
            }
            Kind::ClaudeCode => {
                let id = uuid::Uuid::parse_str(&pending.native)
                    .map_err(|why| failed("invalid_cut_stream", why.to_string()))?;
                let folder = self.root.join("claude-code/sessions").join(id.to_string());
                Ok(process::session_file(
                    &folder,
                    Path::new(&pending.folder.path),
                    id,
                ))
            }
            Kind::OpenCode => unreachable!("OpenCode does not have a session journal"),
        }
    }
}

pub(super) fn present(path: &Path) -> Result<bool, ErrorBody> {
    // Inspect ancestors as well: a redirect at a private journal directory must
    // not make an unrelated file the activation target.
    for parent in path.ancestors().skip(1) {
        match fs::symlink_metadata(parent) {
            Ok(meta) if !meta.is_dir() => return Err(occupied()),
            Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(io_error(error)),
            _ => {}
        }
    }
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.is_file() => Ok(true),
        Ok(_) => Err(occupied()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(io_error(error)),
    }
}

fn occupied() -> ErrorBody {
    failed(
        "receiver_journal_path_taken",
        "the receiver's session journal path is occupied",
    )
}

fn io_error(error: impl std::fmt::Display) -> ErrorBody {
    unavailable(format!("receiver session journal: {error}"))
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

pub(super) fn native(kind: Kind, file: &spool::File) -> Result<String, ErrorBody> {
    let mut reader = BufReader::new(file.open().map_err(io_error)?);
    let bad = |message| failed("invalid_cut_stream", message);
    let mut line = Vec::new();
    let mut id = None;
    while reader.read_until(b'\n', &mut line).map_err(io_error)? != 0 {
        if let Ok(row) = serde_json::from_slice::<Value>(&line) {
            match kind {
                Kind::Pi => {
                    id = (row["type"] == "session")
                        .then(|| row["id"].as_str().map(str::to_owned))
                        .flatten();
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
                Kind::OpenCode => unreachable!("OpenCode does not have a session journal"),
            }
        }
        line.clear();
    }
    id.filter(|id| !id.is_empty())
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
    kind: Kind,
    native: &str,
    newest: Option<&str>,
) -> Result<(), ErrorBody> {
    let mismatch = |reason| digest_mismatch("native_digest_mismatch", reason);
    if !present(path)? {
        return Err(mismatch("the imported journal was not found"));
    }
    check_bytes(
        fs::File::open(path).map_err(io_error)?,
        expected,
        |_| Ok(()),
    )?;
    let invalid = |why: String| failed("invalid_cut_journal", why);
    let found = match kind {
        Kind::Pi => {
            let header = thalamus_harness_pi::session_file::read_header(path);
            if !header.is_some_and(|header| header["id"] == native) {
                return Err(mismatch("Pi read a different session id from the journal"));
            }
            thalamus_harness_pi::content::Journal::verify_path(path, native, newest)
                .map_err(|why| invalid(why.to_string()))?
        }
        Kind::ClaudeCode => {
            // Use the same message index the host builds to serve this journal. Its
            // metadata grows with history, but the verified backup bytes stay on disk.
            let mut reader = Journal::new(path);
            reader.refresh().map_err(|why| invalid(why.to_string()))?;
            if reader.read_through() != expected.len() {
                return Err(invalid(
                    "Claude Code's journal ends in an incomplete record".into(),
                ));
            }
            match newest {
                Some(id) => reader
                    .bodies(&[id])
                    .map_err(|why| invalid(why.to_string()))?
                    .contains_key(id),
                None => true,
            }
        }
        Kind::OpenCode => unreachable!("OpenCode does not have a session journal"),
    };
    if !found {
        return Err(mismatch(
            "the journal does not hold the cut's newest indexed entry",
        ));
    }
    Ok(())
}
