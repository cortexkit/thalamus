//! Files and holder names reserved for Pi sessions started by the runner.

use std::fs;
#[cfg(unix)]
use std::fs::{DirBuilder, OpenOptions};
use std::io::{self, Write};
#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

use serde_json::{json, Value};

const AGENT: &str = "pi-sessions-agent";
const STAGING: &str = ".pi-sessions-agent-stage-";
const AGENT_INVALID: &str = "pi_sessions_agent_invalid";
const LAUNCH_TREE: &str = "pi-session-launch";

pub(crate) fn is_session_holder(id: &str) -> bool {
    id.strip_prefix("pi-session.")
        .is_some_and(|hash| hash.len() == 40 && is_hex(hash))
}

fn is_hex(name: &str) -> bool {
    name.bytes()
        .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

/// An on-demand Pi's holder id and its two separate disk paths.
#[derive(Debug)]
pub struct SessionPaths {
    pub host_id: String,
    pub session_file: PathBuf,
    pub launch_dir: PathBuf,
}

/// Choose the path for a new session. Pi alone creates the file; the caller can persist
/// its parent and reuse it for later launches instead of hashing the key again.
pub fn choose_paths(data: &Path, key: &str) -> io::Result<SessionPaths> {
    let paths = plan_paths(data, key)?;
    let dir = paths.session_file.parent().expect("planned journal");
    let tree = dir.parent().expect("planned session tree");
    let launch_tree = paths.launch_dir.parent().expect("planned launch tree");
    for parent in [tree, dir, launch_tree] {
        #[cfg(windows)]
        super::billing::private_dir(parent)?;
        #[cfg(unix)]
        {
            match DirBuilder::new().mode(0o700).create(parent) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
                Err(error) => return Err(error),
            }
            if !fs::symlink_metadata(parent)?.is_dir() {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    format!("{} is not a real directory", parent.display()),
                ));
            }
        }
    }
    Ok(paths)
}

/// Proposal only: a refused billing declaration must not create the journal folder.
pub(crate) fn plan_paths(data: &Path, key: &str) -> io::Result<SessionPaths> {
    let data = fs::canonicalize(data)?;
    let hash = crate::pi_head::launch_hash(key);
    Ok(SessionPaths {
        // The vault secret also includes `holder.` and must fit in 64 bytes.
        host_id: format!("pi-session.{}", &hash[..40]),
        session_file: super::session_tree(&data).join(&hash).join("session.jsonl"),
        launch_dir: data.join(LAUNCH_TREE).join(hash),
    })
}

pub(super) fn remove_launch_folder(launch_dir: &Path) -> io::Result<()> {
    use crate::billing_roots::{self, ResolveError};
    billing_roots::remove_folder(launch_dir).map_err(|error| match error {
        ResolveError::Redirected(path) => {
            io::Error::other(format!("Pi launch folder redirects to {}", path.display()))
        }
        ResolveError::Io(error) => error,
    })
}

/// Where the session folder stored as `stored` is today. Its full path is stored, so after
/// the data folder came to another place, by a restore or a move, the folder is the one of
/// the same name in today's tree. Without one there, the answer is the stored path.
pub(crate) fn current_dir(data: &Path, stored: &Path) -> PathBuf {
    let today = || {
        let tree = super::session_tree(&fs::canonicalize(data).ok()?);
        let dir = tree.join(stored.file_name()?);
        fs::symlink_metadata(&dir).ok()?.is_dir().then_some(dir)
    };
    today().unwrap_or_else(|| stored.to_owned())
}

pub(super) fn launch_dir(data: &Path, session_dir: &Path) -> Option<PathBuf> {
    let session_dir = current_dir(data, session_dir);
    let data = fs::canonicalize(data).ok()?;
    (session_dir.parent()? == super::session_tree(&data)).then(|| {
        data.join(LAUNCH_TREE)
            .join(session_dir.file_name().expect("session folder name"))
    })
}

/// Reuse the stored directory's name, its hash, rather than regenerating either the
/// journal path or the launch path from the key.
pub(crate) fn stored_paths(
    data: &Path,
    stored: &crate::runner::host::PrivateHostPaths,
) -> Option<SessionPaths> {
    read_stored_paths(data, stored).ok().flatten()
}

/// [`checked_stored_paths`], with `None` when the look says that the session has no folder here.
pub(crate) fn read_stored_paths(
    data: &Path,
    stored: &crate::runner::host::PrivateHostPaths,
) -> io::Result<Option<SessionPaths>> {
    match checked_stored_paths(data, stored) {
        Ok(paths) => Ok(Some(paths)),
        Err(error) if no_folder(&error) => Ok(None),
        Err(error) => Err(error),
    }
}

/// Whether a failed [`checked_stored_paths`] proves that the session has no folder here. Any
/// other failure is a look that didn't succeed, and proves nothing.
pub(crate) fn no_folder(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::NotFound | io::ErrorKind::InvalidData
    )
}

/// The session's paths in today's data folder, checked on the disk.
pub(crate) fn checked_stored_paths(
    data: &Path,
    stored: &crate::runner::host::PrivateHostPaths,
) -> io::Result<SessionPaths> {
    let root = fs::canonicalize(data)?;
    let name = stored
        .session_dir
        .file_name()
        .filter(|_| is_session_holder(&stored.holder_id))
        .ok_or_else(|| {
            let why = "the record names no Pi session directory";
            io::Error::new(io::ErrorKind::InvalidData, why)
        })?;
    let session_dir = super::session_tree(&root).join(name);
    if !fs::symlink_metadata(&session_dir)?.is_dir()
        || fs::canonicalize(&session_dir)? != session_dir
    {
        // Such as a link: what it leads to isn't followed, and the folder can be there again.
        let why = "something else is in the Pi session directory's place";
        return Err(io::Error::other(why));
    }
    Ok(SessionPaths {
        host_id: stored.holder_id.clone(),
        session_file: session_dir.join("session.jsonl"),
        launch_dir: root.join(LAUNCH_TREE).join(name),
    })
}

/// This tree holds only launcher logs. A journal directory's final component
/// names its logs, even if the hash used for new sessions changes.
pub(super) fn sweep_launch_folders(
    data: &Path,
    keep: &std::collections::BTreeSet<std::ffi::OsString>,
) -> io::Result<()> {
    let tree = data.join(LAUNCH_TREE);
    match fs::symlink_metadata(&tree) {
        Ok(meta) if meta.is_dir() => {}
        Ok(_) => return Err(io::Error::other("Pi launch tree is not a real directory")),
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    }
    for entry in fs::read_dir(tree)? {
        let entry = entry?;
        let name = entry.file_name();
        if !keep.contains(&name)
            && name
                .to_str()
                .is_some_and(|name| name.len() == 64 && is_hex(name))
            && entry.file_type()?.is_dir()
        {
            fs::remove_dir_all(entry.path())?;
        }
    }
    Ok(())
}

fn existing_agent(path: &Path) -> Result<Option<PathBuf>, String> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.is_dir() => {
            super::check_agent(path)?;
            fs::canonicalize(path)
                .map(Some)
                .map_err(|error| error.to_string())
        }
        Ok(_) => Err(format!("{} is not a real directory", path.display())),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(format!("reading {}: {error}", path.display())),
    }
}

fn report_agent(health: Option<&crate::health::Health>, error: Option<&str>) {
    if let Some(health) = health {
        health.host_for(
            AGENT,
            error.map(|error| format!("{AGENT_INVALID}: {error}")),
        );
    }
}

/// Remove interrupted builds, then check any already installed agent folder. No agent is
/// created at startup, and an invalid agent does not prevent any other host from starting.
pub(crate) fn check_at_start(data: &Path, health: &crate::health::Health) {
    for entry in fs::read_dir(data).into_iter().flatten().flatten() {
        if entry
            .file_name()
            .to_str()
            .is_some_and(|name| name.starts_with(STAGING))
            && entry.file_type().is_ok_and(|kind| kind.is_dir())
        {
            if let Err(error) = fs::remove_dir_all(entry.path()) {
                tracing::warn!(target: "pi_hosted", %error, path = %entry.path().display(),
                    "could not remove an unfinished Pi agent folder");
            }
        }
    }
    report_agent(
        Some(health),
        existing_agent(&data.join(AGENT)).err().as_deref(),
    );
}

/// Resolve the shared agent on each launch, reporting an operator fault if it cannot be
/// used. An existing folder is checked, never repaired in place.
pub fn prepare_agent(
    data: &Path,
    health: Option<&crate::health::Health>,
) -> Result<PathBuf, Value> {
    let result = ensure_agent(data, || {});
    report_agent(health, result.as_ref().err().map(String::as_str));
    result.map_err(|error| json!({"ok":false, "error":AGENT_INVALID, "message":error}))
}

fn ensure_agent(data: &Path, before_publish: impl FnOnce()) -> Result<PathBuf, String> {
    let path = data.join(AGENT);
    if let Some(agent) = existing_agent(&path)? {
        return Ok(agent);
    }
    let mut builder = tempfile::Builder::new();
    builder.prefix(STAGING);
    #[cfg(unix)]
    builder.permissions(fs::Permissions::from_mode(0o700));
    let stage = builder
        .tempdir_in(data)
        .map_err(|error| format!("staging {}: {error}", path.display()))?;
    // Narrow the empty staging directory before putting anything in it.
    #[cfg(windows)]
    broca_owner_only::repair(stage.path())
        .map_err(|error| format!("making {} private: {error}", stage.path().display()))?;
    for (name, bytes) in [
        (
            "settings.json",
            r#"{"compaction":{"enabled":false},"cacheWarming":"off"}"#,
        ),
        (
            "auth.json",
            r#"{"anthropic":{"type":"api_key","key":"common-auth-placeholder.anthropic"}}"#,
        ),
    ] {
        #[cfg(unix)]
        let mut options = OpenOptions::new();
        #[cfg(windows)]
        let mut options = broca_owner_only::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        options.mode(0o600);
        options
            .open(stage.path().join(name))
            .and_then(|mut out| {
                out.write_all(bytes.as_bytes())
                    .and_then(|()| out.sync_all())
            })
            .map_err(|error| format!("writing {name} for {}: {error}", path.display()))?;
    }
    super::check_agent(stage.path())?;
    before_publish();
    // Ordinary rename can replace an empty directory that appeared after the first check.
    // The filesystem must arbitrate this race so even an invalid winner stays untouched.
    let publish = || crate::publish_new::publish_new(stage.path(), &path);
    match thalamus_harness::files::retry_held(publish) {
        Ok(()) => {
            let _ = stage.keep();
        }
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => drop(stage),
        Err(error) => return Err(format!("installing {}: {error}", path.display())),
    }
    existing_agent(&path)?.ok_or_else(|| format!("{} disappeared", path.display()))
}

#[cfg(all(test, unix))]
mod tests;
