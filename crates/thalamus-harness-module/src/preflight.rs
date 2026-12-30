//! Startup compatibility checks before opening the store or attaching to held hosts.
//!
//! A start runs it after the daemon handshake and before it opens the store, so a build
//! that can't serve what an earlier instance left behind refuses before it displaces
//! anything. The preflight writes nothing:
//! - It reads every holder record and judges only those not proven Gone, by pid and start
//!   time ([`record::absence`]); a Gone record never refuses a start, whatever it names.
//! - It asks each such holder `describe`, all at once, waiting at most the hello wait. That
//!   needs the holder's secret but no generation, and attaches and changes nothing. A
//!   holder that doesn't answer is judged from its record on disk.
//! - Only a protocol this build doesn't serve refuses ([`Compat::problems`]). A held
//!   host's digests never refuse the start: its verdict ([`Compat::verdict`]) is noted for
//!   the start ([`Compat::judged`]), and the start's adoption acts on it.
//! - It reads the store's recorded chain versions through `cortexkit-store`'s read-only
//!   [`cortexkit_store::read_schema_versions`]: no lease, no epoch, no migration and no
//!   removals replay. A chain recorded at a version this build doesn't know refuses.
//!
//! A store whose versions can't be read that way (a cleanly closed store has no write-ahead
//! files to read beside) passes: the start takes the lease and opens it as usual, and reads
//! the versions again before any migration ([`recheck_store`]), since they can move until
//! the lease is held.
//!
//! A refused start stays up, health Degraded naming the refusal, serving nothing; it runs
//! the preflight again every re-ask interval and goes on once it passes
//! ([`crate::wire`]).

use crate::holder_launch::compat::Compat;
use crate::sqlite_integer::read_u64;
use cortexkit_store_types::StorageDescriptor;
use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;
use thalamus_holder::{
    client::{self, ClientError, Credentials},
    protocol::code,
    record::{self, Absence, HolderRecord},
};

/// Why a start was refused: everything it found that this build can't serve.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refusal {
    pub problems: Vec<String>,
    /// What the store has to do with it, which decides what a person is told.
    pub store: Option<StoreProblem>,
    incompatible_holder: bool,
}

/// Why this build can't serve the store it found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StoreProblem {
    /// A newer build wrote it.
    Newer,
    /// A build from before the oldest store this one migrates wrote it.
    Older,
    /// Its versions couldn't be read.
    Unreadable,
    /// The database is damaged.
    Damaged,
}

impl Refusal {
    pub(crate) fn health_cause(&self) -> crate::causes::HarnessCause {
        use crate::causes::HarnessCause as Cause;
        match self.store {
            Some(StoreProblem::Older) => Cause::DataFromMuchOlder,
            Some(StoreProblem::Newer | StoreProblem::Unreadable) => Cause::DataNotOpen,
            Some(StoreProblem::Damaged) => Cause::DatabaseDamaged,
            None if self.incompatible_holder => Cause::OlderProgramsRunning,
            None => Cause::StartUnclear,
        }
    }

    /// The sentence a person reads on health, and in the refusal of a message.
    pub(crate) fn sentence(&self) -> String {
        use crate::wire::start_hold as say;
        match self.store {
            Some(StoreProblem::Newer) => say::NEWER_STORE.into(),
            Some(StoreProblem::Older) => say::OLDER_STORE.into(),
            Some(StoreProblem::Unreadable) => say::start_sentence(&self.problems.join("; ").into()),
            Some(StoreProblem::Damaged) => say::STORE_DAMAGED.into(),
            None => say::RUNNING_HOSTS.into(),
        }
    }
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "start refused by its compatibility preflight: {}",
            self.problems.join("; ")
        )
    }
}

impl std::error::Error for Refusal {}

/// What the preflight learnt of the store's recorded chain versions.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StoreVersions {
    /// No store file yet: a first start.
    Missing,
    /// Each namespace's highest recorded version, every one this build serves.
    Read(BTreeMap<String, u64>),
    /// They can't be read without the lease, for this reason; they are read again once
    /// the store is open and before any migration.
    Unavailable(String),
}

/// Run the whole preflight: every holder record in `data`'s holders folder against
/// `compat`, waiting at most `wait` for each holder's `describe`, and the store
/// `descriptor` names.
pub async fn check(
    data: &Path,
    descriptor: &StorageDescriptor,
    compat: &Compat,
    secrets: &crate::module_secrets::Snapshot,
    wait: Duration,
) -> Result<StoreVersions, Refusal> {
    let (mut problems, incompatible_holder) =
        holder_problems(&thalamus_holder::holders_dir(data), compat, secrets, wait).await;
    let descriptor = descriptor.clone();
    let store = tokio::task::spawn_blocking(move || check_store(&descriptor))
        .await
        .unwrap_or_else(|error| {
            Err(Refusal {
                problems: vec![format!("the store check didn't finish: {error}")],
                store: Some(StoreProblem::Unreadable),
                incompatible_holder: false,
            })
        });
    match store {
        Ok(versions) if problems.is_empty() => Ok(versions),
        Ok(_) => Err(Refusal {
            problems,
            store: None,
            incompatible_holder,
        }),
        Err(store) => {
            problems.extend(store.problems);
            Err(Refusal { problems, ..store })
        }
    }
}

/// What this build can't serve of the holders whose records are in `dir`. Every holder not
/// proven Gone is asked `describe` at once, so the wait is one `wait` whatever their
/// number.
pub async fn check_holders(
    dir: &Path,
    compat: &Compat,
    secrets: &crate::module_secrets::Snapshot,
    wait: Duration,
) -> Vec<String> {
    holder_problems(dir, compat, secrets, wait).await.0
}

async fn holder_problems(
    dir: &Path,
    compat: &Compat,
    secrets: &crate::module_secrets::Snapshot,
    wait: Duration,
) -> (Vec<String>, bool) {
    let mut problems = Vec::new();
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return (problems, false),
        Err(error) => {
            return (
                vec![format!("the holders folder can't be read: {error}")],
                false,
            )
        }
    };
    let mut judged = Vec::new();
    for entry in entries {
        let path = match entry {
            Ok(entry) => entry.path(),
            Err(error) => {
                problems.push(format!("the holders folder can't be read: {error}"));
                continue;
            }
        };
        let name = path
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_default();
        if name.starts_with('.') || path.extension().is_none_or(|ext| ext != "json") {
            continue;
        }
        match record::read_record(&path) {
            // Its processes may still run, and what they speak can't be known.
            Err(error) => problems.push(format!("holder record {name} can't be read: {error}")),
            Ok(None) => {}
            Ok(Some(found)) => {
                if matches!(record::absence(&found), Absence::NotProven(_)) {
                    judged.push(found);
                }
            }
        }
    }
    let answers = futures_util::future::join_all(
        judged
            .iter()
            .map(|found| judge(found, compat, secrets, wait)),
    )
    .await;
    let incompatible_holder = answers.iter().any(|answer| !answer.is_empty());
    problems.extend(answers.into_iter().flatten());
    (problems, incompatible_holder)
}

/// What this build can't serve of the holder `found` names: of the record it describes when
/// it answers within `wait`, otherwise of `found` itself.
async fn judge(
    found: &HolderRecord,
    compat: &Compat,
    secrets: &crate::module_secrets::Snapshot,
    wait: Duration,
) -> Vec<String> {
    let secret = secrets.get(&crate::module_secrets::holder_name(&found.host_id));
    let described =
        match Credentials::of(secret.map(|secret| secret.value.expose().as_slice()), found) {
            Ok(credentials) => tokio::time::timeout(wait, client::describe(&credentials))
                .await
                .ok(),
            Err(_) => None,
        };
    match described {
        Some(Ok(description)) => {
            note_verdict(&description.record, compat, secrets);
            compat.problems(&description.record)
        }
        // The holder answered, and speaks no control protocol this build does.
        Some(Err(ClientError::Refused {
            code: refused,
            message,
        })) if refused == code::PROTOCOL_UNSUPPORTED => {
            let mut problems = vec![format!(
                "{}: the holder speaks no control protocol this build serves ({message})",
                found.host_id
            )];
            problems.extend(compat.problems(found));
            problems
        }
        // Silent, paused or unreachable: judged from what it recorded. The start's adoption
        // doesn't wait on it a second time.
        _ => {
            compat.silent.note(found);
            note_verdict(found, compat, secrets);
            compat.problems(found)
        }
    }
}

fn note_verdict(record: &HolderRecord, compat: &Compat, secrets: &crate::module_secrets::Snapshot) {
    if !crate::module_secrets::has_saved_relay(secrets, record) {
        compat.note_missing_relay(record);
    }
    compat.judged.note(&record.host_id, compat.verdict(record));
}

/// The store's recorded chain versions, read without the lease, or why this build can't
/// serve them: a chain recorded above the version this build knows.
pub fn check_store(descriptor: &StorageDescriptor) -> Result<StoreVersions, Refusal> {
    match cortexkit_store::read_schema_versions(descriptor) {
        Ok(None) => Ok(StoreVersions::Missing),
        Ok(Some(versions)) => {
            check_versions(&versions)?;
            Ok(StoreVersions::Read(versions))
        }
        Err(error) => Ok(StoreVersions::Unavailable(error.to_string())),
    }
}

/// The store's chain versions read again once this instance holds the lease, before any
/// chain migrates: they can move between the preflight and the lease.
///
/// It reads through `store`, the connection this instance has just opened, and never
/// through [`cortexkit_store::read_schema_versions`]. That function opens and closes the
/// store's files itself, and POSIX file locks belong to the process: closing any
/// descriptor of a file drops every lock the process holds on it. Called here, it would
/// drop the lock SQLite keeps on the store's shared-memory file for as long as the store
/// is open, without SQLite knowing. The next process to open the store (a backup, a
/// reader) would then take the shared memory for unused and reset it under this one,
/// which dies with a bus error at its next read or write.
pub fn recheck_store(store: &cortexkit_store::SqliteStore) -> Result<(), Refusal> {
    let read = store.with_conn(|connection| {
        let recorded: bool = connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name = 'cortexkit_schema_version')",
            [],
            |row| row.get(0),
        )?;
        let mut versions = BTreeMap::new();
        if recorded {
            let mut statement = connection.prepare(
                "SELECT namespace, MAX(version) FROM cortexkit_schema_version GROUP BY namespace",
            )?;
            let rows =
                statement.query_map([], |row| Ok((row.get::<_, String>(0)?, read_u64(row, 1)?)))?;
            for row in rows {
                let (namespace, version) = row?;
                versions.insert(namespace, version);
            }
        }
        Ok(versions)
    });
    let versions = read.map_err(|err| Refusal {
        problems: vec![format!("cannot read store chain versions: {err}")],
        store: Some(if err.is_damaged() {
            StoreProblem::Damaged
        } else {
            StoreProblem::Unreadable
        }),
        incompatible_holder: false,
    })?;
    check_versions(&versions)
}

fn check_versions(versions: &BTreeMap<String, u64>) -> Result<(), Refusal> {
    if let Err(detail) = crate::store_schema::check_floor(|name| versions.get(name).copied()) {
        return Err(Refusal {
            problems: vec![format!("store_before_squash_point: {detail}")],
            store: Some(StoreProblem::Older),
            incompatible_holder: false,
        });
    }
    let problems: Vec<_> = crate::cli::chain_versions()
        .into_iter()
        .filter_map(|(namespace, ours)| {
            let recorded = *versions.get(namespace)?;
            (recorded > u64::from(ours)).then(|| {
                format!(
                    "store chain {namespace} is at version {recorded}; this build knows up to {ours}"
                )
            })
        })
        .collect();
    if problems.is_empty() {
        Ok(())
    } else {
        Err(Refusal {
            problems,
            store: Some(StoreProblem::Newer),
            incompatible_holder: false,
        })
    }
}

#[cfg(test)]
pub(crate) mod tests;
