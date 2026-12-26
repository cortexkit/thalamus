//! The module's Pi supervisor and Claude Code host as the move receiver asks them
//! (`agent_data::receive::JournalHost`): where each keeps moved-in sessions, the version it
//! runs, where a moved-in session's journal goes, and how a written journal is checked.
//! The layout and check functions are also used by the receiver's journal tests, which
//! give a fixture root and version.
use crate::agent_data::receive::journal::{io_error, occupied};
use crate::agent_data::receive::{digest_mismatch, failed, JournalHost};
use crate::runner::host::PrivateHostPaths;
use crate::runner::program_refusal::NoProgram;
use cortexkit_role_agent_data::errors::ErrorBody;
use std::io::Seek;
use std::path::{Path, PathBuf};

#[cfg(any(unix, windows))]
#[async_trait::async_trait]
impl JournalHost for crate::pi_hosted::on_demand::Supervisor {
    fn data_root(&self) -> &Path {
        self.data()
    }

    async fn move_version(&self) -> Result<String, NoProgram> {
        crate::pi_hosted::on_demand::Supervisor::move_version(self).await
    }

    fn target(
        &self,
        root: &Path,
        key: &str,
        _native: &str,
        _project: &Path,
        stored: Option<&PrivateHostPaths>,
    ) -> Result<PathBuf, ErrorBody> {
        pi_target(root, key, stored)
    }

    fn pi_paths(&self, key: &str) -> Result<PrivateHostPaths, ErrorBody> {
        pi_paths(self.data(), key)
    }

    fn advance_return_billing_cut(
        &self,
        journal: &Path,
        key: &str,
        native: &str,
        bytes: u64,
    ) -> Result<(), String> {
        self.advance_return_billing_cut(journal, key, native, bytes)
    }

    fn verify(
        &self,
        path: &Path,
        file: std::fs::File,
        _staging: &Path,
        native: &str,
        newest: Option<&str>,
    ) -> Result<bool, ErrorBody> {
        pi_verify(path, file, native, newest)
    }
}

#[async_trait::async_trait]
impl JournalHost for crate::claude_code::host::ClaudeCodeHost {
    fn data_root(&self) -> &Path {
        self.move_data()
    }

    async fn move_version(&self) -> Result<String, NoProgram> {
        crate::claude_code::host::ClaudeCodeHost::move_version(self).await
    }

    fn target(
        &self,
        root: &Path,
        _key: &str,
        native: &str,
        project: &Path,
        _stored: Option<&PrivateHostPaths>,
    ) -> Result<PathBuf, ErrorBody> {
        claude_code_target(root, native, project)
    }

    fn pi_paths(&self, _key: &str) -> Result<PrivateHostPaths, ErrorBody> {
        unreachable!("Pi paths requested from Claude Code")
    }

    fn advance_return_billing_cut(
        &self,
        journal: &Path,
        key: &str,
        native: &str,
        bytes: u64,
    ) -> Result<(), String> {
        self.billing()
            .advance_return_cut(journal, key, native, bytes)
    }

    fn verify(
        &self,
        _path: &Path,
        file: std::fs::File,
        staging: &Path,
        _native: &str,
        newest: Option<&str>,
    ) -> Result<bool, ErrorBody> {
        claude_code_verify(file, staging, newest)
    }
}

/// Where Pi session `key`'s journal goes under the canonical data root `root`: in the
/// session directory a pending move already chose (`stored`), or else a newly planned one.
#[cfg(any(unix, windows))]
pub(crate) fn pi_target(
    root: &Path,
    key: &str,
    stored: Option<&PrivateHostPaths>,
) -> Result<PathBuf, ErrorBody> {
    use crate::pi_hosted::sessions;
    if let Some(paths) = stored {
        return sessions::read_stored_paths(root, paths)
            .map_err(io_error)?
            .map(|paths| paths.session_file)
            .ok_or_else(occupied);
    }
    Ok(sessions::plan_paths(root, key)
        .map_err(io_error)?
        .session_file)
}

/// The holder and session directory a newly moved-in Pi session `key` gets under `data`.
#[cfg(any(unix, windows))]
pub(crate) fn pi_paths(data: &Path, key: &str) -> Result<PrivateHostPaths, ErrorBody> {
    let paths = crate::pi_hosted::sessions::plan_paths(data, key).map_err(io_error)?;
    Ok(PrivateHostPaths {
        holder_id: paths.host_id,
        session_dir: paths
            .session_file
            .parent()
            .expect("Pi journal is in its session directory")
            .to_owned(),
    })
}

/// Whether the Pi journal at `path`, open as `file`, is session `native`'s and holds the
/// newest indexed entry `newest`.
pub(crate) fn pi_verify(
    path: &Path,
    mut file: std::fs::File,
    native: &str,
    newest: Option<&str>,
) -> Result<bool, ErrorBody> {
    let header =
        thalamus_harness_pi::session_file::try_read_header_from(&mut file).map_err(io_error)?;
    if !header.is_some_and(|header| header["id"] == native) {
        return Err(digest_mismatch(
            "native_digest_mismatch",
            "Pi read a different session id from the journal",
        ));
    }
    file.rewind().map_err(io_error)?;
    thalamus_harness_pi::content::Journal::verify_file(path, file, native, newest).map_err(|why| {
        match why {
            thalamus_harness_pi::content::Error::Io(error) => io_error(error),
            why => failed("invalid_cut_journal", why.to_string()),
        }
    })
}

/// Where Claude Code session `native`'s journal goes under the canonical data root `root`,
/// for a session whose project folder is `project`.
pub(crate) fn claude_code_target(
    root: &Path,
    native: &str,
    project: &Path,
) -> Result<PathBuf, ErrorBody> {
    let id = uuid::Uuid::parse_str(native)
        .map_err(|why| failed("invalid_cut_stream", why.to_string()))?;
    let folder = root.join("claude-code/sessions").join(id.to_string());
    Ok(crate::claude_code::process::session_file(
        &folder, project, id,
    ))
}

/// Whether the Claude Code journal open as `file`, staged in `staging`, holds the newest
/// indexed entry `newest`.
pub(crate) fn claude_code_verify(
    file: std::fs::File,
    staging: &Path,
    newest: Option<&str>,
) -> Result<bool, ErrorBody> {
    crate::claude_code::journal::verify_move(file, staging, newest).map_err(|why| {
        if why
            .downcast_ref::<std::io::Error>()
            .is_some_and(|error| error.kind() != std::io::ErrorKind::InvalidData)
            || why.downcast_ref::<rusqlite::Error>().is_some()
        {
            io_error(why)
        } else {
            failed("invalid_cut_journal", why.to_string())
        }
    })
}

/// A Pi or Claude Code host at a fixture data root, running `version`, that lays out and
/// checks journals the way the module's real hosts do.
#[cfg(test)]
pub(crate) struct FixtureHost {
    pub kind: crate::agent_data::receive::Kind,
    pub root: PathBuf,
    pub version: Result<String, NoProgram>,
}

#[cfg(test)]
#[async_trait::async_trait]
impl JournalHost for FixtureHost {
    fn data_root(&self) -> &Path {
        &self.root
    }

    async fn move_version(&self) -> Result<String, NoProgram> {
        self.version.clone()
    }

    fn target(
        &self,
        root: &Path,
        key: &str,
        native: &str,
        project: &Path,
        stored: Option<&PrivateHostPaths>,
    ) -> Result<PathBuf, ErrorBody> {
        match self.kind {
            crate::agent_data::receive::Kind::Pi => pi_target(root, key, stored),
            _ => claude_code_target(root, native, project),
        }
    }

    fn pi_paths(&self, key: &str) -> Result<PrivateHostPaths, ErrorBody> {
        pi_paths(&self.root, key)
    }

    fn advance_return_billing_cut(
        &self,
        _journal: &Path,
        _key: &str,
        _native: &str,
        _bytes: u64,
    ) -> Result<(), String> {
        Err("the fixture host has no billing roots".into())
    }

    fn verify(
        &self,
        path: &Path,
        file: std::fs::File,
        staging: &Path,
        native: &str,
        newest: Option<&str>,
    ) -> Result<bool, ErrorBody> {
        match self.kind {
            crate::agent_data::receive::Kind::Pi => pi_verify(path, file, native, newest),
            _ => claude_code_verify(file, staging, newest),
        }
    }
}
