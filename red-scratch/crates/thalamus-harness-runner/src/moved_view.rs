//! The first view of a session moved onto this runner from another host, as it waits in
//! the module's `moved-views` folder for the runner to install it. The module's
//! `install-moved-view` command puts it there.

use std::path::{Path, PathBuf};

use cortexkit_role_compaction::view::View;
use serde::Deserialize;

/// The folder, under the module's data folder, where moved views wait.
pub fn folder(root: &Path) -> PathBuf {
    root.join("moved-views")
}

/// A provider's answer for a moved session: its first view and a tag floor. New harness
/// translations number the destination from their own cut, not from this reply.
#[derive(Clone, Debug, Deserialize, PartialEq, serde::Serialize)]
pub struct Waiting {
    pub view: View,
    pub tag_checkpoint: u64,
}

/// Route names that can also name a waiting view on every supported system.
pub fn valid_session_name(session: &str) -> bool {
    !session.is_empty()
        && session.len() <= 128
        && session
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
}

fn file(dir: &Path, session: &str) -> Result<PathBuf, String> {
    if !valid_session_name(session) {
        return Err(format!("{session:?} isn't a session id"));
    }
    Ok(dir.join(format!("{session}.json")))
}

/// Check a provider's answer: the view's checksum holds, it has a cut (it must cover the
/// moved history), and the checkpoint is a number.
pub fn check(bytes: &[u8]) -> Result<Waiting, String> {
    let waiting: Waiting = serde_json::from_slice(bytes)
        .map_err(|error| format!("not a moved view ({{\"view\", \"tag_checkpoint\"}}): {error}"))?;
    validate(waiting)
}

pub fn check_value(value: serde_json::Value) -> Result<Waiting, String> {
    validate(serde_json::from_value(value).map_err(|error| error.to_string())?)
}

/// [`check_value`] for a chat that moves with its sealed history. Its first view needs a cut only
/// when the chat has closed messages, which the caller knows.
pub fn check_first(value: serde_json::Value) -> Result<Waiting, String> {
    whole(serde_json::from_value(value).map_err(|error| error.to_string())?)
}

fn whole(waiting: Waiting) -> Result<Waiting, String> {
    if waiting.view.verify() {
        Ok(waiting)
    } else {
        Err("the view's checksum doesn't hold".into())
    }
}

fn validate(waiting: Waiting) -> Result<Waiting, String> {
    let waiting = whole(waiting)?;
    if crate::neutral::views::cut_through(&waiting.view).is_none() {
        return Err("the view has no cut, so it wouldn't cover the moved history".into());
    }
    Ok(waiting)
}

/// The moved view waiting for `session`, if there is one.
pub fn waiting(dir: &Path, session: &str) -> Result<Option<Waiting>, String> {
    // A session name that cannot be used as a file name cannot have a pending moved view.
    let Ok(path) = file(dir, session) else {
        return Ok(None);
    };
    match std::fs::read(&path) {
        Ok(bytes) => check(&bytes).map(Some),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(format!("reading {}: {error}", path.display())),
    }
}

/// Remove `session`'s waiting view, once it is installed.
pub fn remove(dir: &Path, session: &str) -> Result<(), String> {
    let Ok(path) = file(dir, session) else {
        return Ok(());
    };
    match std::fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.to_string()),
    }
}

/// Put `bytes`, a checked provider answer, in the folder for `session`, owner-only.
/// Never overwrites the destination, even if another writer publishes to it after
/// the existence check.
pub fn put(dir: &Path, session: &str, bytes: &[u8]) -> Result<PathBuf, String> {
    put_with(dir, session, bytes, |_| {})
}

pub fn put_with(
    dir: &Path,
    session: &str,
    bytes: &[u8],
    before_publish: impl FnOnce(&Path),
) -> Result<PathBuf, String> {
    use std::io::Write;
    let path = file(dir, session)?;
    #[cfg(unix)]
    std::fs::create_dir_all(dir).map_err(|error| format!("creating {}: {error}", dir.display()))?;
    #[cfg(windows)]
    broca_owner_only::create_dir_all(dir)
        .and_then(|()| broca_owner_only::repair(dir))
        .map_err(|error| format!("creating private directory {}: {error}", dir.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))
            .map_err(|error| error.to_string())?;
    }
    let already_waiting = || format!("a moved view already waits for {session}");
    if path.exists() {
        return Err(already_waiting());
    }
    let staged = dir.join(format!(".{session}.json.{}", std::process::id()));
    #[cfg(unix)]
    let mut options = std::fs::OpenOptions::new();
    #[cfg(windows)]
    let mut options = broca_owner_only::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let write_error = |error| format!("writing {}: {error}", path.display());
    let written = {
        let mut out = options.open(&staged).map_err(write_error)?;
        out.write_all(bytes).and_then(|()| out.sync_all())
    };
    let published = written.map_err(write_error).and_then(|()| {
        before_publish(&path);
        std::fs::hard_link(&staged, &path).map_err(|error| {
            if error.kind() == std::io::ErrorKind::AlreadyExists {
                already_waiting()
            } else {
                write_error(error)
            }
        })
    });
    let _ = std::fs::remove_file(&staged);
    published.map(|()| path)
}
