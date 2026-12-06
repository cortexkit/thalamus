//! The first view of a session moved onto this runner from another host.
//!
//! A compaction provider moves a session's history in offline (Magic Context's
//! `move-in`) and answers with the session's first view and a tag floor:
//! `{"view": <View>, "tag_checkpoint": N}`. The session's first model
//! request must already render with that view, or it would send the whole moved history
//! to the model. So `ck-thalamus-harness install-moved-view --data <module data folder>
//! --session <id> --from <file>` puts the answer in the module's `moved-views` folder,
//! and the runner installs it before the session's next step: checked as
//! `session.apply_view` checks a view, then applied (`Runner::install_moved_view`). It
//! works whether the module is running or stopped, and writes nothing but that file.

use std::ffi::OsString;
use std::path::{Path, PathBuf};

use cortexkit_role_compaction::view::View;
use serde::Deserialize;

pub const SUBCOMMAND: &str = "install-moved-view";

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
pub(crate) fn valid_session_name(session: &str) -> bool {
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
fn check(bytes: &[u8]) -> Result<Waiting, String> {
    let waiting: Waiting = serde_json::from_slice(bytes)
        .map_err(|error| format!("not a moved view ({{\"view\", \"tag_checkpoint\"}}): {error}"))?;
    validate(waiting)
}

pub(crate) fn check_value(value: serde_json::Value) -> Result<Waiting, String> {
    validate(serde_json::from_value(value).map_err(|error| error.to_string())?)
}

fn validate(waiting: Waiting) -> Result<Waiting, String> {
    if !waiting.view.verify() {
        return Err("the view's checksum doesn't hold".into());
    }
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
fn put(dir: &Path, session: &str, bytes: &[u8]) -> Result<PathBuf, String> {
    put_with(dir, session, bytes, |_| {})
}

fn put_with(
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

#[derive(Debug, PartialEq, Eq)]
struct Args {
    data: PathBuf,
    session: String,
    from: PathBuf,
}

fn parse(args: Vec<OsString>) -> Result<Args, String> {
    let try_here = || crate::cli::try_help(SUBCOMMAND);
    let (mut data, mut session, mut from) = (None, None, None);
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        let mut value = |name: &str| {
            args.next()
                .filter(|v| !v.is_empty())
                .ok_or(format!("{name} requires a value\n{}", try_here()))
        };
        match arg.to_str() {
            Some("--data") if data.is_none() => data = Some(PathBuf::from(value("--data")?)),
            Some("--session") if session.is_none() => {
                session = Some(
                    value("--session")?
                        .into_string()
                        .map_err(|_| format!("--session must be text\n{}", try_here()))?,
                )
            }
            Some("--from") if from.is_none() => from = Some(PathBuf::from(value("--from")?)),
            _ => {
                return Err(format!(
                    "unknown argument: {}\n{}",
                    arg.to_string_lossy(),
                    try_here()
                ))
            }
        }
    }
    Ok(Args {
        data: data.ok_or(format!(
            "--data <module data folder> is required\n{}",
            try_here()
        ))?,
        session: session.ok_or(format!("--session <id> is required\n{}", try_here()))?,
        from: from.ok_or(format!("--from <file> is required\n{}", try_here()))?,
    })
}

/// Run the subcommand; answers the process exit code.
pub fn run(args: Vec<OsString>) -> i32 {
    if crate::cli::contains_help(&args) {
        if let Some(usage) = crate::cli::command_usage(SUBCOMMAND) {
            println!("{usage}");
            return 0;
        }
    }
    let result = parse(args).and_then(|args| {
        let bytes = std::fs::read(&args.from)
            .map_err(|error| format!("reading {}: {error}", args.from.display()))?;
        let waiting = check(&bytes)?;
        let path = put(&folder(&args.data), &args.session, &bytes)?;
        Ok((path, waiting))
    });
    match result {
        Ok((path, waiting)) => {
            println!(
                "{} waits in {}; it is installed before the session's next step",
                serde_json::json!({"version": waiting.view.version, "tag_checkpoint": waiting.tag_checkpoint}),
                path.display()
            );
            0
        }
        Err(error) => {
            eprintln!("install-moved-view: {error}");
            2
        }
    }
}

#[cfg(test)]
mod tests;
