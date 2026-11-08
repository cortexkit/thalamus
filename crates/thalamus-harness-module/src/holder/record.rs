//! The holder record, `<module data>/holders/<host id>.json`.
//!
//! The module that launches a holder writes the first record (holder, host id, control
//! endpoint) before it releases the holder; from then on the holder is its only writer, and
//! a module asks the holder for any change over the control protocol. Every write replaces
//! the whole file under a temporary name, synced and renamed into place, readable by this
//! user alone, so a reader sees one whole record or the one before it.
//!
//! The record is read by later builds than the one that wrote it, so unknown fields are
//! ignored when it is read and new fields are optional.

use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use thalamus_harness::process_identity::{proven_gone_with, IdentityError, ProcessIdentity};

/// The record shape this build writes.
pub const RECORD_VERSION: u32 = 1;

/// Why a holder ended its host. A closed set: when a later module start finds the record
/// with every recorded process gone, it ends the runs still active on that host with the
/// reason that maps from this one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExitReason {
    /// The host exited on its own.
    HostExited,
    /// The keeper died on its own, and the holder stopped the host it no longer parents.
    KeeperLost,
    /// A fenced `stop` from the attached module instance completed.
    Stopped,
    /// No module instance attached within the orphan bound, so the holder stopped its host.
    OrphanStop,
}

impl ExitReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::HostExited => "host_exited",
            Self::KeeperLost => "keeper_lost",
            Self::Stopped => "stopped",
            Self::OrphanStop => "orphan_stop",
        }
    }
}

/// The holder process: its identity, the executable it runs and that file's digest, and the
/// control protocol it speaks.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HolderEntry {
    pub identity: ProcessIdentity,
    pub exe_digest: String,
    pub protocol: String,
}

/// The keeper: its identity and the protocol the holder speaks with it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeeperEntry {
    pub identity: ProcessIdentity,
    pub protocol: String,
}

/// The host: its identity and what kind of host it is (`opencode2`, `pi`, or a test's).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostEntry {
    pub identity: ProcessIdentity,
    pub kind: String,
}

/// The plugin the host loads: its folder, that folder's digest, and every plugin protocol
/// version a plugin generation of this host has spoken.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PluginEntry {
    #[serde(default)]
    pub path: Option<PathBuf>,
    #[serde(default)]
    pub digest: String,
    #[serde(default)]
    pub protocols_in_use: BTreeSet<String>,
}

/// A hosted Pi head's own facts.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PiEntry {
    pub head: String,
    pub session_file: PathBuf,
    pub launch_token_hash: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HolderRecord {
    pub version: u32,
    pub host_id: String,
    pub holder: HolderEntry,
    /// Absent until the holder recorded its keeper, which it does before the keeper forks
    /// the host.
    #[serde(default)]
    pub keeper: Option<KeeperEntry>,
    /// Absent until the holder recorded the host, which it does before the host runs.
    #[serde(default)]
    pub host: Option<HostEntry>,
    /// The holder's control listener, `127.0.0.1:<port>`.
    pub control_endpoint: String,
    #[serde(default)]
    pub launch_digest: String,
    #[serde(default)]
    pub plugin: PluginEntry,
    /// The highest generation any module instance attached at; a `hello` must exceed it,
    /// except a reconnect of that same instance at that same generation.
    #[serde(default)]
    pub highest_generation: u64,
    /// The instance that attached at [`Self::highest_generation`].
    #[serde(default)]
    pub instance: Option<String>,
    #[serde(default)]
    pub pi: Option<PiEntry>,
    /// The executable file the holder and its keeper run. On Linux it is the module's own
    /// executable as `/proc/self/exe` names it (nothing is copied); elsewhere it is the pin
    /// the module made for its build. It is removed only once every holder and keeper whose
    /// record names it is proven gone.
    pub pin: PathBuf,
    /// The holder has ended its host and is exiting: progress only. A start still classifies
    /// the record by its recorded identities.
    #[serde(default)]
    pub stopped: bool,
    #[serde(default)]
    pub exit_reason: Option<ExitReason>,
    /// The host's wait status, when the keeper reported it.
    #[serde(default)]
    pub exit_status: Option<i32>,
}

/// A host id names files, so it is kept to characters every file system takes.
pub fn valid_host_id(host_id: &str) -> bool {
    !host_id.is_empty()
        && host_id.len() <= 100
        && !host_id.starts_with('.')
        && host_id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
}

pub fn record_path(dir: &Path, host_id: &str) -> PathBuf {
    dir.join(format!("{host_id}.json"))
}

pub fn secret_path(dir: &Path, host_id: &str) -> PathBuf {
    dir.join(format!("{host_id}.secret"))
}

pub fn stop_report_path(dir: &Path, host_id: &str) -> PathBuf {
    dir.join(format!("{host_id}.stop-report.json"))
}

pub fn holder_log_path(dir: &Path, host_id: &str) -> PathBuf {
    dir.join(format!("{host_id}.holder.log"))
}

pub fn host_log_path(dir: &Path, host_id: &str) -> PathBuf {
    dir.join(format!("{host_id}.host.log"))
}

/// Create `dir` (and its parents) readable by this user alone.
pub fn private_dir(dir: &Path) -> io::Result<()> {
    std::fs::create_dir_all(dir)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

/// Replace `path` with `bytes`, readable by this user alone: written under a temporary name
/// in the same folder, synced, renamed into place, and the folder synced.
pub fn write_private_atomically(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let dir = path
        .parent()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "no parent folder"))?;
    let name = path
        .file_name()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "no file name"))?;
    let partial = dir.join(format!(
        ".{}.{}.partial",
        name.to_string_lossy(),
        std::process::id()
    ));
    {
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create(true).truncate(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(&partial)?;
        file.write_all(bytes)?;
        file.sync_all()?;
    }
    std::fs::rename(&partial, path)?;
    std::fs::File::open(dir)?.sync_all()
}

pub fn write_record(path: &Path, record: &HolderRecord) -> io::Result<()> {
    let mut bytes = serde_json::to_vec_pretty(record)?;
    bytes.push(b'\n');
    write_private_atomically(path, &bytes)
}

/// The record at `path`; `None` when there is none. A record that can't be read or parsed is
/// an error, never taken for none: its processes may still run.
pub fn read_record(path: &Path) -> io::Result<Option<HolderRecord>> {
    match std::fs::read(path) {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

/// The one writer of a record once the holder is released. Every change goes through
/// [`Self::update`], which applies it to the record in memory and writes the whole record
/// before the next change may start, so two changes made at once never lose either one.
#[derive(Clone)]
pub struct RecordWriter {
    path: PathBuf,
    record: Arc<Mutex<HolderRecord>>,
}

impl RecordWriter {
    pub fn new(path: PathBuf, record: HolderRecord) -> Self {
        Self {
            path,
            record: Arc::new(Mutex::new(record)),
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// The record as last written.
    pub fn snapshot(&self) -> HolderRecord {
        self.record
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// Apply `change` and write the record. A write that fails leaves the record in memory
    /// as it was, so memory never claims what the file doesn't hold.
    pub fn update<T>(&self, change: impl FnOnce(&mut HolderRecord) -> T) -> io::Result<T> {
        let mut record = self.record.lock().unwrap_or_else(|p| p.into_inner());
        let mut next = record.clone();
        let answer = change(&mut next);
        write_record(&self.path, &next)?;
        *record = next;
        Ok(answer)
    }
}

/// What the recorded identities say, read now, judged in launch order: the holder is
/// recorded first, then the keeper (before it forks the host), then the host (before it
/// runs). A missing keeper means no keeper and no host ran; a missing host means no host ran.
/// Only processes recorded before a missing one could have launched it, so a record whose
/// every recorded identity is proven gone is [`Absence::Gone`] whatever it lacks.
#[derive(Debug, PartialEq, Eq)]
pub enum Absence {
    /// Every recorded process is proven gone.
    Gone,
    /// At least one recorded process is not proven gone: it is alive, or its identity
    /// couldn't be read. Named by role (`holder`, `keeper` or `host`).
    NotProven(Vec<&'static str>),
}

/// [`Absence`] of `record`'s processes, read with `read`.
pub fn absence_with(
    record: &HolderRecord,
    mut read: impl FnMut(u32) -> Result<Option<ProcessIdentity>, IdentityError>,
) -> Absence {
    let mut present = Vec::new();
    let roles = [
        ("holder", Some(&record.holder.identity)),
        (
            "keeper",
            record.keeper.as_ref().map(|keeper| &keeper.identity),
        ),
        ("host", record.host.as_ref().map(|host| &host.identity)),
    ];
    for (role, identity) in roles {
        if let Some(identity) = identity {
            if !proven_gone_with(identity, &mut read) {
                present.push(role);
            }
        }
    }
    if present.is_empty() {
        Absence::Gone
    } else {
        Absence::NotProven(present)
    }
}

/// [`absence_with`] reading the live process table.
pub fn absence(record: &HolderRecord) -> Absence {
    absence_with(record, thalamus_harness::process_identity::read_identity)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn identity(pid: u32) -> ProcessIdentity {
        ProcessIdentity {
            pid,
            start: format!("boot:{pid}"),
            group: 4000,
            uid: 501,
        }
    }

    fn record() -> HolderRecord {
        HolderRecord {
            version: RECORD_VERSION,
            host_id: "opencode2".into(),
            holder: HolderEntry {
                identity: identity(4100),
                exe_digest: "sha256:aa".into(),
                protocol: super::super::protocol::HOLDER_PROTOCOL.into(),
            },
            keeper: None,
            host: None,
            control_endpoint: "127.0.0.1:4000".into(),
            launch_digest: String::new(),
            plugin: PluginEntry::default(),
            highest_generation: 0,
            instance: None,
            pi: None,
            pin: "/proc/self/exe".into(),
            stopped: false,
            exit_reason: None,
            exit_status: None,
        }
    }

    /// The record is written owner-only and whole, reads back equal, and a later build's
    /// extra fields don't stop this build reading it.
    #[test]
    fn a_record_reads_back_and_tolerates_fields_a_later_build_adds() {
        let dir = tempfile::tempdir().unwrap();
        let path = record_path(dir.path(), "opencode2");
        assert_eq!(read_record(&path).unwrap(), None);
        write_record(&path, &record()).unwrap();
        assert_eq!(read_record(&path).unwrap(), Some(record()));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }
        let mut later: serde_json::Value = serde_json::to_value(record()).unwrap();
        later["a_later_field"] = serde_json::json!({"x": 1});
        std::fs::write(&path, later.to_string()).unwrap();
        assert_eq!(read_record(&path).unwrap(), Some(record()));
        std::fs::write(&path, b"{\"version\":1").unwrap();
        assert!(read_record(&path).is_err());
    }

    /// The holder is the record's only writer, and it serializes its changes: many changes
    /// made at once, each raising the generation or adding a plugin protocol, leave the
    /// highest generation and every protocol in the file.
    #[test]
    fn concurrent_updates_lose_neither_the_generation_nor_a_protocol() {
        let dir = tempfile::tempdir().unwrap();
        let path = record_path(dir.path(), "opencode2");
        write_record(&path, &record()).unwrap();
        let writer = RecordWriter::new(path.clone(), record());
        let threads: Vec<_> = (1..=32u64)
            .map(|n| {
                let writer = writer.clone();
                std::thread::spawn(move || {
                    if n % 2 == 0 {
                        writer
                            .update(|record| {
                                record.highest_generation = record.highest_generation.max(n)
                            })
                            .unwrap();
                    } else {
                        writer
                            .update(|record| {
                                record
                                    .plugin
                                    .protocols_in_use
                                    .insert(format!("thalamus-plugin/{n}"))
                            })
                            .unwrap();
                    }
                })
            })
            .collect();
        for thread in threads {
            thread.join().unwrap();
        }
        let written = read_record(&path).unwrap().unwrap();
        assert_eq!(written.highest_generation, 32);
        assert_eq!(
            written.plugin.protocols_in_use,
            (1..=32u64)
                .filter(|n| n % 2 == 1)
                .map(|n| format!("thalamus-plugin/{n}"))
                .collect()
        );
        assert_eq!(writer.snapshot(), written);
    }

    /// A record is Gone only when every recorded identity is proven gone; a missing keeper
    /// or host counts as never launched. A failed read, or a live process, is not proof.
    #[test]
    fn a_partial_record_is_judged_by_what_it_recorded() {
        let mut partial = record();
        let gone = |_: u32| Ok(None);
        assert_eq!(absence_with(&partial, gone), Absence::Gone);
        let holder_alive = |pid: u32| Ok((pid == 4100).then(|| identity(4100)));
        assert_eq!(
            absence_with(&partial, holder_alive),
            Absence::NotProven(vec!["holder"])
        );
        partial.keeper = Some(KeeperEntry {
            identity: identity(4200),
            protocol: super::super::KEEPER_PROTOCOL.into(),
        });
        partial.host = Some(HostEntry {
            identity: identity(4300),
            kind: "test".into(),
        });
        let host_alive = |pid: u32| Ok((pid == 4300).then(|| identity(4300)));
        assert_eq!(
            absence_with(&partial, host_alive),
            Absence::NotProven(vec!["host"])
        );
        let unreadable = |pid: u32| {
            if pid == 4200 {
                Err(IdentityError::Io(io::Error::other("unreadable")))
            } else {
                Ok(None)
            }
        };
        assert_eq!(
            absence_with(&partial, unreadable),
            Absence::NotProven(vec!["keeper"])
        );
        // A reused pid is a different process: the recorded one is gone.
        let reused = |pid: u32| {
            Ok(Some(ProcessIdentity {
                start: "boot:other".into(),
                ..identity(pid)
            }))
        };
        assert_eq!(absence_with(&partial, reused), Absence::Gone);
    }

    #[test]
    fn host_ids_name_portable_files() {
        for good in ["opencode2", "pi-head.alpha_1"] {
            assert!(valid_host_id(good), "{good}");
        }
        for bad in ["", ".hidden", "a/b", "a b", "ä"] {
            assert!(!valid_host_id(bad), "{bad}");
        }
    }
}
