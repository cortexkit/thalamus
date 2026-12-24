//! The holder record, `<module data>/holders/<host id>.json`.
//!
//! The module that launches a holder writes the first record (holder, host id, control
//! endpoint) before it releases the holder; from then on the holder is its only writer, and
//! a module asks the holder for any change over the control protocol. Every write replaces
//! the whole file under a temporary name, synced and renamed into place, readable by this
//! user alone, so a reader sees one whole record or the one before it.
//!
//! The record is read by other builds than the one that wrote it, earlier ones too after a
//! rollback, so unknown fields are ignored when it is read (in every type it embeds) and
//! new fields are optional. A record whose `version` is above [`RECORD_VERSION`] is
//! unreadable: a later build changed what its fields mean, so this build can't know what
//! the record says, and every reader treats an unreadable record as held, never as gone.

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
    /// Wall-clock milliseconds when the holder recorded the host, before it could run.
    /// Absent in records written by older holders; process start identities are not clocks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub launched_at_ms: Option<u64>,
}

/// The plugin the host loads: its folder, content digest and protocol requirements.
/// Launch seeds the inventory from the endpoint's version constant; requests without
/// a version field cannot be used to infer which protocol the plugin requires.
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
    /// The algorithm that computed [`Self::launch_digest`] and the plugin's digest; absent
    /// in a record an earlier build wrote.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub digest_algorithm: Option<String>,
    /// The launch received a per-host vault relay capability. Offline placement can
    /// read this marker, but adoption still checks the separate Claustrum entry.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub relay_provisioned: bool,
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
    dir.join(format!("{host_id}.stop-report"))
}

pub fn holder_log_path(dir: &Path, host_id: &str) -> PathBuf {
    dir.join(format!("{host_id}.holder.log"))
}

pub fn host_log_path(dir: &Path, host_id: &str) -> PathBuf {
    dir.join(format!("{host_id}.host.log"))
}

/// Where the previous launch's copy of `log` is kept: its name with `.prev` appended.
pub fn previous_log_path(log: &Path) -> PathBuf {
    let mut name = log.as_os_str().to_owned();
    name.push(".prev");
    PathBuf::from(name)
}

/// Open `path` as the log of a new launch, creating new files owner-only. Move the
/// previous log to [`previous_log_path`], replacing the older copy when rotation succeeds.
///
/// A move that fails (the file held open elsewhere, a permission) must not stop a launch:
/// the log is then opened for append, as before, and the error is answered beside it for
/// the caller to log.
pub(crate) fn open_launch_log(path: &Path) -> io::Result<(std::fs::File, Option<io::Error>)> {
    let previous = previous_log_path(path);
    let kept = match std::fs::rename(path, &previous) {
        Ok(()) => {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = std::fs::set_permissions(&previous, std::fs::Permissions::from_mode(0o600));
            }
            None
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => None,
        // Said with both paths: the error alone ("Is a directory", say) may be about either.
        Err(error) => Some(io::Error::new(
            error.kind(),
            format!("moving it to {}: {error}", previous.display()),
        )),
    };
    #[cfg(unix)]
    let mut options = std::fs::OpenOptions::new();
    #[cfg(windows)]
    let mut options = broca_owner_only::OpenOptions::new();
    options.create(true);
    if kept.is_none() {
        options.write(true).truncate(true);
    } else {
        options.append(true);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    Ok((options.open(path)?, kept))
}

/// Create `dir` and any missing parents, and restrict access to `dir` to this user.
pub fn private_dir(dir: &Path) -> io::Result<()> {
    #[cfg(unix)]
    std::fs::create_dir_all(dir)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))?;
    }
    #[cfg(windows)]
    {
        broca_owner_only::create_dir_all(dir)?;
        broca_owner_only::repair(dir)?;
    }
    Ok(())
}

#[cfg(windows)]
pub(super) fn open_private_log(path: &Path) -> io::Result<std::fs::File> {
    broca_owner_only::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(path)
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
        #[cfg(unix)]
        let mut options = std::fs::OpenOptions::new();
        #[cfg(windows)]
        let mut options = broca_owner_only::OpenOptions::new();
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
    #[cfg(unix)]
    std::fs::File::open(dir)?.sync_all()?;
    // Windows can flush the file contents, but std cannot open a directory for syncing.
    Ok(())
}

pub fn write_record(path: &Path, record: &HolderRecord) -> io::Result<()> {
    let mut bytes = serde_json::to_vec_pretty(record)?;
    bytes.push(b'\n');
    write_private_atomically(path, &bytes)
}

/// The record at `path`; `None` when there is none. A record that can't be read or parsed,
/// or that a later build wrote in a version this one doesn't know, is an error, never taken
/// for none: its processes may still run.
pub fn read_record(path: &Path) -> io::Result<Option<HolderRecord>> {
    let record: HolderRecord = match std::fs::read(path) {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    if record.version > RECORD_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "the record is version {}, newer than this build's {RECORD_VERSION}",
                record.version
            ),
        ));
    }
    Ok(Some(record))
}

/// The one writer of a record once the holder is released. Every change goes through
/// [`Self::update`], which applies it to the record in memory and writes the whole record
/// before the next change may start, so two changes made at once never lose either one.
#[derive(Clone)]
pub(crate) struct RecordWriter {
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

    #[allow(
        dead_code,
        reason = "The writer's callers currently need no access to its path."
    )]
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

/// The pinned executables a start must keep, by the holder records in the holders folder.
#[derive(Debug, PartialEq, Eq)]
pub enum PinsInUse {
    /// A record couldn't be read, so any pin may be in use: keep them all.
    All,
    /// The pins named by a record whose holder or keeper isn't proven gone.
    These(BTreeSet<PathBuf>),
}

impl PinsInUse {
    /// Whether what is pinned at `path` must stay. Pins are matched by name: each program, or
    /// the folder around its app ([`thalamus_host_supervisor::app_folder`]), is named after the
    /// build it holds, in the one pin folder.
    pub fn keeps(&self, path: &Path) -> bool {
        match self {
            Self::All => true,
            Self::These(pins) => pins.iter().any(|pin| {
                let around = thalamus_host_supervisor::app_folder(pin).and_then(Path::parent);
                let named = around.unwrap_or(pin).file_name();
                named.is_some() && named == path.file_name()
            }),
        }
    }
}

/// [`PinsInUse`] by the records in `dir`. A pinned file stays while any holder or keeper
/// whose record names it is not proven gone: one still running, one whose identity read
/// failed, or one left Unknown. Removing it then would leave a keeper or holder of an earlier
/// build executing a file that no longer exists, and a keeper that re-executes it could not.
pub fn pins_in_use(dir: &Path) -> PinsInUse {
    pins_in_use_with(dir, thalamus_harness::process_identity::read_identity)
}

/// [`pins_in_use`] with the identity read passed in.
pub fn pins_in_use_with(
    dir: &Path,
    mut read: impl FnMut(u32) -> Result<Option<ProcessIdentity>, IdentityError>,
) -> PinsInUse {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return PinsInUse::These(BTreeSet::new())
        }
        Err(_) => return PinsInUse::All,
    };
    let mut pins = BTreeSet::new();
    for entry in entries {
        let Ok(entry) = entry else {
            return PinsInUse::All;
        };
        let path = entry.path();
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with('.') || path.extension().is_none_or(|ext| ext != "json") {
            continue;
        }
        let Ok(Some(record)) = read_record(&path) else {
            return PinsInUse::All;
        };
        let holder_gone = proven_gone_with(&record.holder.identity, &mut read);
        let keeper_gone = record
            .keeper
            .as_ref()
            .is_none_or(|keeper| proven_gone_with(&keeper.identity, &mut read));
        if !(holder_gone && keeper_gone) {
            pins.insert(record.pin);
        }
    }
    PinsInUse::These(pins)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn identity(pid: u32) -> ProcessIdentity {
        ProcessIdentity {
            pid,
            start: format!("boot:{pid}"),
            group: 4000,
            #[cfg(unix)]
            uid: 501,
            #[cfg(windows)]
            uid: "S-1-5-21-501".into(),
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
            digest_algorithm: None,
            relay_provisioned: false,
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
        // Every identity the record embeds tolerates a field a later build adds too.
        later["holder"]["identity"]["boot"] = serde_json::json!("b-1");
        later["holder"]["a_later_field"] = serde_json::json!(true);
        std::fs::write(&path, later.to_string()).unwrap();
        assert_eq!(read_record(&path).unwrap(), Some(record()));
        std::fs::write(&path, b"{\"version\":1").unwrap();
        assert!(read_record(&path).is_err());
    }

    /// A record a later build wrote in a version this build doesn't know is unreadable,
    /// never read as if it said what this build's fields mean.
    #[test]
    fn a_record_of_a_later_version_is_unreadable() {
        let dir = tempfile::tempdir().unwrap();
        let path = record_path(dir.path(), "opencode2");
        let mut later: serde_json::Value = serde_json::to_value(record()).unwrap();
        later["version"] = serde_json::json!(RECORD_VERSION + 1);
        std::fs::write(&path, later.to_string()).unwrap();
        let error = read_record(&path).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert!(
            error.to_string().contains("newer than this build's"),
            "{error}"
        );
    }

    #[test]
    fn a_host_launch_time_is_optional_and_survives_record_updates() {
        let dir = tempfile::tempdir().unwrap();
        let path = record_path(dir.path(), "opencode2");
        let mut old = serde_json::to_value(record()).unwrap();
        old["host"] = serde_json::json!({"identity": identity(4300), "kind": "opencode2"});
        std::fs::write(&path, old.to_string()).unwrap();
        let mut read = read_record(&path).unwrap().unwrap();
        assert_eq!(read.host.as_ref().unwrap().launched_at_ms, None);
        read.host.as_mut().unwrap().launched_at_ms = Some(1_700_000_000_123);
        write_record(&path, &read).unwrap();
        let writer = RecordWriter::new(path.clone(), read.clone());
        writer
            .update(|record| record.highest_generation += 1)
            .unwrap();
        let updated = read_record(&path).unwrap().unwrap();
        assert_eq!(updated.host, read.host);
        assert_eq!(updated.highest_generation, read.highest_generation + 1);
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
            launched_at_ms: None,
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

    /// A pin stays while a holder or keeper whose record names it may still run, including
    /// one whose identity read fails; it goes once both are proven gone. A record that can't
    /// be read keeps every pin.
    #[test]
    fn a_pin_stays_while_any_holder_or_keeper_naming_it_is_not_proven_gone() {
        let dir = tempfile::tempdir().unwrap();
        let pin = |build: &str| PathBuf::from(format!("/data/host-supervisor/{build}"));
        let mut running = record();
        running.host_id = "running".into();
        running.pin = pin("build-one");
        running.keeper = Some(KeeperEntry {
            identity: identity(4200),
            protocol: super::super::KEEPER_PROTOCOL.into(),
        });
        let mut unreadable = record();
        unreadable.host_id = "unreadable".into();
        unreadable.holder.identity = identity(5100);
        unreadable.pin = pin("build-two");
        let mut ended = record();
        ended.host_id = "ended".into();
        ended.holder.identity = identity(6100);
        ended.pin = pin("build-three");
        for record in [&running, &unreadable, &ended] {
            write_record(&record_path(dir.path(), &record.host_id), record).unwrap();
        }
        // The first record's keeper runs, the second's holder can't be read, the third's
        // processes are gone.
        let read = |pid: u32| match pid {
            4200 => Ok(Some(identity(4200))),
            5100 => Err(IdentityError::Io(io::Error::other("unreadable"))),
            _ => Ok(None),
        };
        let in_use = pins_in_use_with(dir.path(), read);
        assert!(in_use.keeps(&pin("build-one")));
        assert!(in_use.keeps(&pin("build-two")));
        assert!(!in_use.keeps(&pin("build-three")));
        assert!(!in_use.keeps(&pin("build-four")));
        let app = PinsInUse::These(BTreeSet::from([pin(
            "build-five-app/Third-Party Harnesses.app/Contents/MacOS/ck-thalamus-harness",
        )]));
        assert!(app.keeps(&pin("build-five-app")));
        assert!(!app.keeps(&pin("build-six-app")));
        assert!(!app.keeps(&pin("ck-thalamus-harness")));
        // The keeper's stop report and the logs beside the records are not records.
        std::fs::write(stop_report_path(dir.path(), "running"), b"{}").unwrap();
        std::fs::write(holder_log_path(dir.path(), "running"), b"log").unwrap();
        assert_eq!(pins_in_use_with(dir.path(), read), in_use);
        std::fs::write(record_path(dir.path(), "broken"), b"{").unwrap();
        assert_eq!(pins_in_use_with(dir.path(), |_| Ok(None)), PinsInUse::All);
        assert_eq!(
            pins_in_use_with(&dir.path().join("none"), |_| Ok(None)),
            PinsInUse::These(BTreeSet::new())
        );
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
