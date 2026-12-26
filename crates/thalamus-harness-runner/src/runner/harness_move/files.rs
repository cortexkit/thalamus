use super::{move_hosts::MoveHosts, unavailable, Direction, Intent, Refusal};
use crate::agent_data::receive::stage::{mkdir, sync_directory};
use sha2::{Digest, Sha256};
use std::{
    fs,
    io::{self, BufRead, Read, Seek, Write},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

pub struct Files {
    pub file: Option<PathBuf>,
    pub list: PathBuf,
    pub staged_file: PathBuf,
    pub staged_list: PathBuf,
    pub spool: PathBuf,
    /// Set for a journal that its harness goes on writing as soon as it has opened it, which a
    /// start that fails later has done already.
    grows: bool,
}

#[derive(Clone, serde::Deserialize, serde::Serialize)]
#[cfg_attr(any(test, feature = "test-seams"), derive(Default))]
pub struct Seal {
    digest: String,
    identity: (u64, u64),
}

impl Seal {
    pub fn sha256(&self) -> &str {
        &self.digest
    }

    pub fn record(path: &Path, deadline: Instant) -> Result<Self, Refusal> {
        let file = crate::private_fs::open_regular(path).map_err(unavailable)?;
        Ok(Self {
            digest: digest_file(&file, Some(deadline))?,
            identity: thalamus_harness::files::volume_identity(&file).map_err(unavailable)?,
        })
    }

    pub fn open(&self, path: &Path) -> Result<fs::File, Refusal> {
        let file = verified(path, &self.digest)?;
        if thalamus_harness::files::volume_identity(&file).map_err(unavailable)? != self.identity {
            return Err(unavailable(format!("move output path {} no longer names the recorded file; move the unexpected file aside before aborting", path.display())));
        }
        Ok(file)
    }

    /// Whether the recorded file is at `path` and begins with the recorded bytes, whatever
    /// whole lines its harness has added since.
    pub(super) fn begins(&self, path: &Path) -> Result<bool, Refusal> {
        let file = crate::private_fs::open_regular(path).map_err(unavailable)?;
        if thalamus_harness::files::volume_identity(&file).map_err(unavailable)? != self.identity {
            return Ok(false);
        }
        let mut file = io::BufReader::new(file);
        let mut digest = Sha256::new();
        let mut line = Vec::new();
        loop {
            line.clear();
            if file.read_until(b'\n', &mut line).map_err(unavailable)? == 0 {
                return Ok(false);
            }
            digest.update(&line);
            if format!("{:x}", digest.clone().finalize()) == self.digest {
                return Ok(true);
            }
        }
    }
}

pub(super) fn clean_previews(root: &Path, startup: bool) -> io::Result<()> {
    const DAY: Duration = Duration::from_secs(24 * 60 * 60);
    let dir = root.join("harness-move-previews");
    for path in children(&dir)? {
        let path = path?.path();
        let metadata = match fs::symlink_metadata(&path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        if !metadata.is_dir()
            && (startup || metadata.modified()?.elapsed().is_ok_and(|age| age >= DAY))
        {
            remove_file(&path)?;
        }
    }
    Ok(())
}

pub(super) fn clean_stale_spools(
    root: &Path,
    mut active: impl FnMut(uuid::Uuid) -> Result<bool, Refusal>,
) -> Result<(), Refusal> {
    for (subfolder, reverse) in [("claude-code/sessions", false), ("harness-moves", true)] {
        for dir in children(&root.join(subfolder)).map_err(unavailable)? {
            let dir = dir.map_err(unavailable)?;
            if !dir.file_type().map_err(unavailable)?.is_dir() {
                continue;
            }
            let name = dir.file_name();
            let Some(name) = name.to_str() else {
                continue;
            };
            let id = if reverse {
                name.strip_prefix("ses_").unwrap_or(name)
            } else {
                name
            };
            let Ok(id) = uuid::Uuid::parse_str(id) else {
                continue;
            };
            let spool = dir.path().join(".harness-move-spool");
            if fs::symlink_metadata(&spool).is_ok() && !active(id)? {
                remove(&spool)?;
            }
        }
    }
    Ok(())
}

fn children(dir: &Path) -> io::Result<impl Iterator<Item = io::Result<fs::DirEntry>>> {
    let entries = if crate::private_fs::directory_chain(dir)? {
        Some(fs::read_dir(dir)?)
    } else {
        None
    };
    Ok(entries.into_iter().flatten())
}

impl Files {
    pub fn new(root: &Path, intent: &Intent, hosts: &dyn MoveHosts) -> Self {
        if matches!(
            intent.direction(),
            Direction::ToOpenCode | Direction::ToAntigravity | Direction::ToPi
        ) {
            // The destination host takes the staged rows at publish: OpenCode 2 imports
            // them, and Antigravity writes them into a conversation of its own. Pi's own
            // folder holds its journal alone, so the rest of a move to Pi stands here too.
            let grows = intent.direction() == Direction::ToPi;
            let session = root.join("harness-moves").join(intent.native());
            return Self {
                file: grows
                    .then(|| hosts.import_pi_path(root, &intent.destination).ok())
                    .flatten(),
                grows,
                list: session.join("move-list.json"),
                staged_file: session.join(".harness-move-import"),
                staged_list: session.join(".harness-move-list"),
                spool: session.join(".harness-move-spool"),
            };
        }
        let session = root
            .join("claude-code/sessions")
            .join(intent.id.to_string());
        let file = hosts.claude_session_file(
            &session,
            Path::new(
                intent
                    .claude_project
                    .as_deref()
                    .expect("Claude moves resolve a project"),
            ),
            intent.id,
        );
        Self {
            list: file.with_extension("move-list.json"),
            file: Some(file),
            staged_file: session.join(".harness-move-journal"),
            staged_list: session.join(".harness-move-list"),
            spool: session.join(".harness-move-spool"),
            grows: false,
        }
    }

    /// Where the destination's harness reads the journal of a move that writes one.
    pub(super) fn journal(&self) -> Result<&Path, Refusal> {
        self.file
            .as_deref()
            .ok_or_else(|| unavailable("the new session's folder could not be resolved"))
    }

    pub fn prepare(&self) -> Result<(), Refusal> {
        parents(&self.list)
    }

    pub fn publish(&self, journal: &Seal, list: &Seal) -> Result<(), Refusal> {
        // Check both staged outputs before giving either a final name.
        journal.open(&self.staged_file)?;
        list.open(&self.staged_list)?;
        if let Some(file) = &self.file {
            publish(&self.staged_file, file, journal)?;
        }
        publish(&self.staged_list, &self.list, list)
    }

    pub fn discard(&self, digests: Option<(&Seal, &Seal)>) -> Result<(), Refusal> {
        if let Some((journal, list)) = digests {
            if let Some(file) = &self.file {
                if self.grows {
                    remove_grown(file, journal)?;
                } else {
                    remove_owned(file, journal)?;
                }
            }
            remove_owned(&self.list, list)?;
        }
        self.clear_staging()
    }

    pub fn remove_list(&self, digest: &Seal) -> Result<(), Refusal> {
        remove_owned(&self.list, digest)
    }

    pub fn clear_staging(&self) -> Result<(), Refusal> {
        remove(&self.staged_file)?;
        remove(&self.staged_list)?;
        remove(&self.spool)
    }
}

pub(super) fn parents(path: &Path) -> Result<(), Refusal> {
    let parents: Vec<_> = path.ancestors().skip(1).collect();
    for dir in parents.into_iter().rev() {
        match fs::symlink_metadata(dir) {
            Ok(meta) if meta.is_dir() => (),
            Ok(_) => return Err(unavailable(format!("{} is not a directory", dir.display()))),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                mkdir(dir).map_err(|e| unavailable(e.message))?
            }
            Err(error) => return Err(unavailable(error)),
        }
    }
    Ok(())
}

pub(super) fn persist(file: tempfile::NamedTempFile, path: &Path) -> Result<(), Refusal> {
    file.as_file().sync_all().map_err(unavailable)?;
    file.persist(path).map_err(unavailable)?;
    sync_directory(path.parent().expect("move output has a parent"))
        .map_err(|e| unavailable(e.message))
}

pub fn write<T: serde::Serialize>(path: &Path, body: &T) -> Result<(), Refusal> {
    parents(path)?;
    let mut file =
        crate::private_fs::temp_file_in(path.parent().expect("move output has a parent"))
            .map_err(unavailable)?;
    serde_json::to_writer(&mut file, body).map_err(unavailable)?;
    file.write_all(b"\n").map_err(unavailable)?;
    persist(file, path)
}

/// Write the whole file `path`. A file that is there already is replaced at once.
pub(super) fn write_bytes(path: &Path, bytes: &[u8]) -> Result<(), Refusal> {
    parents(path)?;
    let mut file =
        crate::private_fs::temp_file_in(path.parent().expect("move output has a parent"))
            .map_err(unavailable)?;
    file.write_all(bytes).map_err(unavailable)?;
    persist(file, path)
}

pub(super) fn digest(path: &Path, deadline: Instant) -> Result<String, Refusal> {
    let file = crate::private_fs::open_regular(path).map_err(unavailable)?;
    digest_file(&file, Some(deadline))
}

fn digest_file(mut file: &fs::File, deadline: Option<Instant>) -> Result<String, Refusal> {
    let mut digest = Sha256::new();
    let mut buf = [0; 64 * 1024];
    loop {
        if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            return Err(unavailable("translation exceeded the staging time budget"));
        }
        let n = file.read(&mut buf).map_err(unavailable)?;
        if n == 0 {
            break;
        }
        digest.update(&buf[..n]);
    }
    Ok(format!("{:x}", digest.finalize()))
}

pub(super) fn verified(path: &Path, expected: &str) -> Result<fs::File, Refusal> {
    verify(path, expected, || {
        unavailable(format!("move output at {} does not match the recorded digest; restore the recorded bytes to retry, or abort", path.display()))
    })
}

pub(super) fn verify(
    path: &Path,
    expected: &str,
    mismatch: impl FnOnce() -> Refusal,
) -> Result<fs::File, Refusal> {
    let mut file = crate::private_fs::open_regular(path).map_err(unavailable)?;
    if digest_file(&file, None)? != expected {
        return Err(mismatch());
    }
    file.rewind().map_err(unavailable)?;
    Ok(file)
}

fn publish(from: &Path, to: &Path, expected: &Seal) -> Result<(), Refusal> {
    match fs::hard_link(from, to) {
        Ok(()) => (),
        // A crash can leave the journal linked but not yet admitted. Never replace
        // an existing journal; only recognize the exact bytes staged for this move.
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => (),
        Err(error) => return Err(unavailable(error)),
    }
    expected.open(to)?;
    sync_directory(to.parent().expect("move output has a parent"))
        .map_err(|e| unavailable(e.message))
}

fn check_owned(path: &Path, expected: &Seal) -> Result<(), Refusal> {
    if expected.open(path).is_err() {
        return Err(unavailable(format!(
            "move output path {} is occupied; move the unexpected file aside to retry abort",
            path.display()
        )));
    }
    Ok(())
}

fn remove_owned(path: &Path, expected: &Seal) -> Result<(), Refusal> {
    let parent = path.parent().expect("move output has a parent");
    if !crate::private_fs::directory_chain(parent).map_err(unavailable)? {
        return Ok(());
    }
    if fs::symlink_metadata(path).is_err_and(|e| e.kind() == io::ErrorKind::NotFound) {
        return Ok(());
    }
    check_owned(path, expected)?;
    remove(path)
}

/// [`remove_owned`] for a journal its harness may have added to, with the folder that held
/// nothing else.
fn remove_grown(path: &Path, expected: &Seal) -> Result<(), Refusal> {
    let parent = path.parent().expect("move output has a parent");
    if !crate::private_fs::directory_chain(parent).map_err(unavailable)? {
        return Ok(());
    }
    if !fs::symlink_metadata(path).is_err_and(|e| e.kind() == io::ErrorKind::NotFound) {
        if !expected.begins(path)? {
            return Err(unavailable(format!(
                "move output path {} is occupied; move the unexpected file aside to retry abort",
                path.display()
            )));
        }
        remove(path)?;
    }
    let _ = fs::remove_dir(parent);
    Ok(())
}

fn remove(path: &Path) -> Result<(), Refusal> {
    if remove_file(path).map_err(unavailable)? {
        sync_directory(path.parent().expect("move output has a parent"))
            .map_err(|e| unavailable(e.message))?;
    }
    Ok(())
}

pub(crate) fn remove_file(path: &Path) -> io::Result<bool> {
    crate::private_fs::remove_regular(path).inspect_err(|error| {
        tracing::warn!(path = %path.display(), %error, "could not remove private move file");
    })
}

#[cfg(all(test, unix))]
#[test]
fn stale_move_spool_cleanup_refuses_a_linked_claude_root() {
    let root = crate::tests::module_data_dir();
    let outside = crate::tests::module_data_dir();
    let session = outside
        .path()
        .join("sessions")
        .join(uuid::Uuid::new_v4().to_string());
    fs::create_dir_all(&session).unwrap();
    let spool = session.join(".harness-move-spool");
    fs::write(&spool, b"unrelated data").unwrap();
    let link = root.path().join("claude-code");
    std::os::unix::fs::symlink(outside.path(), &link).unwrap();

    let refusal = clean_stale_spools(root.path(), |_| Ok(false)).unwrap_err();
    assert!(refusal
        .message
        .contains("claude-code is not a real directory"));
    assert!(link.is_symlink());
    assert_eq!(
        fs::read(&spool).expect("foreign spool was removed"),
        b"unrelated data"
    );
}
