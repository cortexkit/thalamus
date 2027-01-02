//! `restore-install`: place a restored copy of a module's store over the live one.
//!
//! Engram restores a module's store as a plain SQLite file (`store.db` with no `-wal`
//! or `-shm`) into a directory the operator picks. Nothing places it automatically:
//! the operator stops the module and runs `<binary> restore-install <restored-db>
//! [--into <dir>]`. The harness module calls [`command_with_marker`] with a [`Module`]
//! that describes its store.
//!
//! The restore detection this crate does on open only works if placement leaves two
//! things alone: the `store.high-water` sidecar must stay exactly as it is (it is the
//! record of the live store a restored copy is compared with), and the old store's
//! `-wal` and `-shm` must never be replayed onto the restored copy. So the command:
//!
//! 1. checks the restored file on its own (exists, no journal beside it, a SQLite
//!    file, `PRAGMA integrity_check`, this module's migration namespaces and owner,
//!    no namespace ahead of this binary), opened read-only and immutable;
//! 2. takes the store's single-writer lease with
//!    [`cortexkit_store::acquire_store_lease`], which is refused while the module
//!    holds the store, and keeps it until the command ends;
//! 3. runs the module's placement guard, if any, before recovering interrupted installs
//!    or checking the restored copy against the live store (same owner, same store id);
//! 4. copies the file into `restore-undo/<UTC stamp>/` beside the live store, fsyncs
//!    it, and migrates and verifies the copy under [`StoreLease::open_scratch`], or,
//!    for a module whose store keeps a removals journal, under
//!    [`StoreLease::open_scratch_with_removals`], which first replays every removal
//!    the live journal records onto the copy;
//! 5. moves `store.db`, `store.db-wal`, `store.db-shm` and `store.db-journal` into the
//!    same undo folder, renames the verified copy to `store.db` and fsyncs the
//!    directory on Unix. What belongs to the copy (its files of closed messages, say)
//!    changes places in the same exchange ([`placing`]), so the store and its files are
//!    all the restored ones or all the old ones. Windows flushes file contents but has no
//!    directory fsync; the undo copy and placing journal support recovery, not power-loss
//!    durability of directory entries.
//!
//! Taking the lease raises its epoch and creates the directory and lease file if
//! needed. The command can also repair an interrupted install before refusing the
//! new copy. A failure after the live files move attempts to put them back and
//! reports if that fails. An interrupted placement leaves a `PLACING` file in the
//! undo folder. After checking the restored file and taking the lease, the next run
//! uses that file to recover before comparing the new copy with the live store.
//!
//! [`restore`] takes a whole [`Backup`] into use, also on a computer whose store is another
//! one, and [`undo`] goes back to what an undo folder holds. `restore <folder>` and
//! `restore --undo <folder>` are their command line ([`command`]).
//!
//! The restore detection itself does not run here. It writes the sidecar, which this
//! command must not touch, so it runs on the module's next start.

use std::ffi::{OsStr, OsString};
use std::fmt;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub mod command;
pub(crate) mod here_store;
mod payer_carry;
mod placing;
pub mod progress;
mod service_run;

#[cfg(test)]
#[path = "restore_install/restore_contract_tests.rs"]
mod contract_tests;

use cortexkit_store::{
    acquire_store_lease, Isolation, Migration, RemovalsHandler, SqliteOpenOptions, SqliteStore,
    StorageBackend, StorageDescriptor, StoreError, StoreLease,
};
use rusqlite::{Connection, OpenFlags, OptionalExtension};

pub use crate::sidecar::FileId;
use crate::sidecar::SIDECAR_FILE;

/// Present in the data directory while a restore whose undo folder the caller named
/// (outside `restore-undo/`) is exchanging files: names that undo folder.
pub const EXTERNAL_UNDO_FILE: &str = "restore-external-undo.json";

/// The subcommand both binaries answer to.
pub const SUBCOMMAND: &str = "restore-install";
/// The live store's file name inside the data directory.
pub const STORE_FILE: &str = "store.db";
/// The folder, beside the live store, that holds each install's previous files.
pub const UNDO_DIR: &str = "restore-undo";
/// A module's explicit obligation to finish a backup restore before it serves.
pub const RESTORE_FROM_BACKUP: &str = "restore-from-backup";
/// Present in an undo folder from just before the live files move until the new ones are
/// in place. Finding it means an earlier exchange stopped part-way.
pub const PLACING_FILE: &str = "PLACING";

/// The live store's files that leave the directory with it. The `-wal`, `-shm` and
/// `-journal` belong to the old file: replayed onto the restored copy they would
/// write the old store's newest pages into it.
pub const MOVED_ASIDE: [&str; 5] = [
    "store.db",
    "store.db-wal",
    "store.db-shm",
    "store.db-journal",
    RESTORE_FROM_BACKUP,
];

/// The folder of sealed old messages that a store's rows name. A restore from a backup
/// brings it along ([`stage_tree`]); every other placement leaves the live one alone.
pub const CLOSED_HISTORY: &str = "closed-history";
/// The folder of the removals journal, which cortexkit-store keeps beside the store.
pub const REMOVALS_DIR: &str = "removals";
/// The folder of the module's payer store.
pub const PAYER_DIR: &str = "payer";
/// The payer store's file inside [`PAYER_DIR`].
pub const PAYER_FILE: &str = "payer.db";

pub use payer_carry::{pending_payer_carries, PayerCarry, PAYER_CARRIED};

/// Check the payer records without writing the live store or its journals.
pub fn check_payer_here(module: &Module<'_>, dir: &Path) -> Result<(), Refusal> {
    match &module.payer {
        Some(companion) => {
            payer_carry::check_here(&dir.join(PAYER_DIR).join(PAYER_FILE), companion)
        }
        None => Ok(()),
    }
}

/// The journal files SQLite may keep beside a database. A restored file with any of
/// them beside it is not the plain file Engram produces, and its contents are not
/// the file's alone.
const JOURNALS: [&str; 3] = ["-wal", "-shm", "-journal"];

/// Checks the live data directory under the writer lease before placement starts.
pub type PlacementGuard = fn(&Path) -> Result<(), Refusal>;

/// Checks the restored file's recorded versions before it is copied or migrated.
pub type VersionGuard = fn(&[(String, u32)]) -> Result<(), Refusal>;

/// A module's optional participation in an undo, under the writer lease. The path is
/// the data directory. After a crash the module's next start repairs its own state.
pub type UndoFiles = fn(&Path, UndoPhase<'_>) -> Result<(), Refusal>;

pub enum UndoPhase<'a> {
    /// Read the leaving store and fill in the selection. Do not change any files.
    Select(&'a Connection, &'a mut UndoSelection),
    /// The paths are checked, the undo is confirmed and the plan is durable. The module
    /// may change its own bookkeeping for these extra paths before any file moves.
    Prepare(&'a [String]),
    /// Preparation failed or the command put the renames back. Repair any bookkeeping
    /// changed by preparation; a repair error does not replace the original error.
    RolledBack,
}

#[derive(Debug, Default)]
pub struct UndoSelection {
    /// Existing paths relative to the data folder.
    pub paths: Vec<String>,
    pub stayed: Vec<Stayed>,
}

/// Why an item did not go with its store.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Stayed {
    pub name: String,
    pub reason: String,
}

/// Merge from a migrated snapshot of the live store into the staged backup. Both
/// stores are closed; only the staged files may be changed. Return the bytes copied
/// in addition to the database snapshots, and update the optional startup marker.
pub type Carry = fn(&CarryFiles<'_>, &mut Option<Vec<u8>>) -> Result<u64, Refusal>;

pub struct CarryFiles<'a> {
    pub staged: &'a Path,
    pub live_copy: &'a Path,
    pub live_dir: &'a Path,
    pub same_store: bool,
    pub reporter: &'a progress::SharedReporter,
}

/// What a binary tells the command about its own store.
#[derive(Clone)]
pub struct Module<'a> {
    /// The binary's name, used in every printed line.
    pub binary: &'a str,
    /// The module id the store's owner row must name.
    pub module_id: &'a str,
    /// The module id the module's high-water check writes into `store.high-water`.
    /// A sidecar naming another module is not used for the store-id comparison.
    pub high_water_module_id: &'a str,
    /// The storage namespace to lease under when the restored file records no owner.
    /// The daemon delivers `default`.
    pub default_namespace: &'a str,
    /// Where `--into` points when it is not given: the module's normal data directory.
    pub default_dir: PathBuf,
    /// Migration namespaces every store of this module carries. A file with none of
    /// them is another module's store.
    pub identifying_namespaces: &'a [&'a str],
    /// Each namespace's highest migration version in this binary, as
    /// `--migration-chains` prints them.
    pub chains: Vec<(String, u32)>,
    pub check_versions: Option<VersionGuard>,
    /// Run this binary's migrations on the copy. The store is a scratch store under
    /// the held lease. It must not open the high-water sidecar: that would rewrite it.
    #[allow(clippy::type_complexity)]
    pub migrate: &'a dyn Fn(Arc<SqliteStore>) -> Result<(), VerifyError>,
    /// Refuse placement for module-specific state that can outlive the writer, such
    /// as a surviving host. Runs under the writer lease before touching live files.
    pub check_placement: Option<PlacementGuard>,
    /// The module's removals handler, when its store keeps a removals journal
    /// (`<dir>/removals/journal`). With one, the copy is opened with
    /// [`StoreLease::open_scratch_with_removals`]: every removal the LIVE journal
    /// records is replayed onto the copy before anything in the live directory moves,
    /// so content the module deleted after the backup was taken is never placed. The
    /// journal lives outside `store.db`, so an older copy does not carry it back.
    /// `None` for a module that keeps no journal; its copy is opened with
    /// [`StoreLease::open_scratch`], which refuses a live store that has one.
    pub removals: Option<&'a dyn RemovalsHandler>,
    /// How many chats a store holds that aren't over.
    pub chats: Option<CountChats>,
    /// Preserve the live chats during whole backup placement, even with `--replace`.
    pub carry: Option<Carry>,
    pub undo_files: Option<UndoFiles>,
    /// The module's payer store, when it has one: a backup's copy is checked like the store.
    pub payer: Option<Companion<'a>>,
    /// The folders at the top of [`CLOSED_HISTORY`] that belong to the computer they were
    /// written on, and are never taken from a backup.
    pub closed_history_local: &'a [&'a str],
    /// Ask the service about a restore run (`restore.run`). Answers its reply, or why there
    /// is none. `None` refuses every call with `--run`.
    #[allow(clippy::type_complexity)]
    pub ask_run: Option<&'a dyn Fn(&str) -> Result<serde_json::Value, String>>,
    /// Asked before the exchange, after the new files are staged. A refusal discards staging.
    /// `restore --run` sets it itself, so a binary leaves it `None`.
    #[allow(clippy::type_complexity)]
    pub confirm: Option<&'a dyn Fn() -> Result<(), Refusal>>,
}

/// Counts the chats in a store opened read-only, also one of an older schema. The second
/// argument says that the store is a backup's copy, whose chats don't all come back.
pub type CountChats = fn(&Connection, bool) -> rusqlite::Result<u64>;

/// Another SQLite store of the module, which travels with its main one.
#[derive(Clone)]
pub struct Companion<'a> {
    /// The namespace its owner row names, under the module's own id.
    pub namespace: &'a str,
    /// As [`Module::identifying_namespaces`].
    pub identifying_namespaces: &'a [&'a str],
    /// As [`Module::chains`].
    pub chains: Vec<(String, u32)>,
}

/// Why the module's migrations refused the copy.
#[derive(Debug)]
pub enum VerifyError {
    /// The copy records a version of a namespace above this binary's chain.
    Ahead {
        namespace: String,
        recorded: u32,
        chain: u32,
    },
    /// Anything else that stops this build from opening the copy.
    Other(String),
}

/// Apply one migration chain to the copy, refusing a recorded version above it.
pub fn apply(store: &SqliteStore, namespace: &str, chain: &[Migration]) -> Result<(), VerifyError> {
    let outcome = store
        .migrate(namespace, chain)
        .map_err(|e| VerifyError::Other(format!("migrate {namespace}: {e}")))?;
    if outcome.store_ahead() {
        return Err(VerifyError::Ahead {
            namespace: namespace.into(),
            recorded: outcome.recorded,
            chain: outcome.chain_max,
        });
    }
    Ok(())
}

/// The parsed command line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Request {
    /// The restored file to place.
    pub scratch: PathBuf,
    /// The live data directory, holding `store.db`.
    pub into: PathBuf,
}

/// A test-only failure point. Production always passes [`Fault::None`].
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    None,
    /// Once the live files moved aside, fail as a rename error would, so they are put back.
    FailAfterUndo,
    /// Stop there as a killed process would: nothing is put back.
    CrashAfterUndo,
    /// Stop once everything but the store itself is in place.
    CrashBeforeStore,
    /// Fail there as a rename error would.
    FailBeforeStore,
    /// Stop right after so many renames.
    CrashAfterRename(usize),
}

/// What a successful install did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Placed {
    /// The new `store.db`.
    pub store: PathBuf,
    /// The undo folder holding the previous files.
    pub undo: PathBuf,
    /// The names that were moved into the undo folder, `store.db` first.
    pub moved: Vec<String>,
    /// What could not be moved with the leaving store, with the reason for each item.
    pub stayed: Vec<Stayed>,
    /// Why the live store could not be read, when it could not. Its files were moved
    /// into the undo folder like any other.
    pub live_unreadable: Option<String>,
    /// Whether a restored [`CLOSED_HISTORY`] folder was placed with the store.
    pub closed_history: bool,
}

/// What else of a backup is taken into use together with its store ([`restore`]).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Backup {
    pub removals: Option<PathBuf>,
    pub closed_history: Option<PathBuf>,
    /// The payer store's file.
    pub payer: Option<PathBuf>,
    /// For an interactive restore only: permit setting an unreadable live store aside.
    pub replace: bool,
    /// Do everything but the placement, and leave no trace of it.
    pub check: bool,
    /// A caller's empty folder for this restore's undo files and staging, instead of
    /// making a folder under `restore-undo/`.
    pub undo_dir: Option<PathBuf>,
}

/// What a run learned on its way, also one that is then refused.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Seen {
    /// The chats in the files that are, or would be, taken into use.
    pub comes_back: Option<u64>,
    /// The chats that would be lost. `None` also when the live store can't be read.
    pub here_now: Option<u64>,
    /// The live store can't be read, so nobody can say what a restore would put aside.
    pub unreadable: bool,
    /// The room that the placement takes beside the backup's own files, which it copies. The
    /// disk may need less, where a copy shares its blocks. `None` until it is known.
    pub needs_bytes: Option<u64>,
}

/// Why the command refused or failed. Each has a stable code for the refusal line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refusal {
    Usage(String),
    ScratchMissing(PathBuf),
    ScratchIsLive(PathBuf),
    ScratchHasJournal(PathBuf),
    NotSqlite(PathBuf),
    ScratchUnreadable(String),
    IntegrityFailed(String),
    ForeignStore(String),
    StoreBeforeSquashPoint(String),
    NamespaceAhead {
        namespace: String,
        recorded: u32,
        chain: u32,
    },
    /// An entry's declared format number is above what this program reads.
    FormatAhead {
        name: String,
        recorded: u64,
        readable: u64,
    },
    /// `--run` was passed, and the service didn't confirm that this step may act now.
    RunUnknown(String),
    /// The copy has applied more journaled removals than the live journal holds: it
    /// is newer than the journal beside the live store, so that journal cannot be the
    /// one the copy was written with.
    CopyAheadOfRemovals {
        journal_seq: u64,
        copy_seq: u64,
    },
    /// The copy has applied journaled removals, but the live directory has no
    /// removals journal to check it against (for example a new machine where only
    /// `store.db` was restored).
    RemovalsJournalMissing {
        copy_seq: u64,
        dir: PathBuf,
    },
    /// The live removals journal cannot be read, or is damaged before its last line,
    /// or its record numbers have a gap or a repeat.
    RemovalsJournalUnreadable(String),
    /// The live removals journal names another store owner.
    RemovalsOwnerMismatch(String),
    /// This module keeps no removals journal, but the live store (or the copy) has
    /// adopted one, so this build cannot replay it.
    RemovalsHandlerRequired,
    ModuleRunning(String),
    HostsMayBeAlive(String),
    /// Nobody can say what a store that can't be read held.
    HereUnreadable(String),
    /// Spending records may not be set aside as unreadable chats can be.
    PayerUnreadable(String),
    /// The folder doesn't hold this module's store as the backup service restores it.
    BackupWithoutStore(String),
    /// The backup's own description can't be read, or describes another module's.
    BackupDescriptionUnreadable(String),
    /// The folder isn't the undo folder of a finished placement in this directory.
    UndoFolderUnknown(PathBuf),
    /// The folder's files went back before.
    UndoFolderUsed(PathBuf),
    /// Another store was placed after the restore that this folder belongs to.
    UndoFolderOutOfOrder(PathBuf),
    /// Something took a file out of the undo folder.
    UndoFolderIncomplete {
        folder: PathBuf,
        missing: String,
    },
    StoreIdMismatch {
        restored: String,
        /// The store id the comparison was made against.
        live: String,
        /// Where `live` was read: `store.high-water`, or the live store when there is
        /// no usable sidecar.
        source: String,
        /// The live data directory, for the advice in the message.
        dir: PathBuf,
    },
    InterruptedInstall(String),
    VerifyFailed(String),
    PlaceFailed {
        detail: String,
        rolled_back: bool,
    },
    Io(String),
}

impl Refusal {
    /// The stable name printed on the refusal line.
    pub fn code(&self) -> &'static str {
        match self {
            Self::Usage(_) => "usage",
            Self::ScratchMissing(_) => "restored-file-missing",
            Self::ScratchIsLive(_) => "restored-file-is-live-store",
            Self::ScratchHasJournal(_) => "restored-file-has-journal",
            Self::NotSqlite(_) => "not-sqlite",
            Self::ScratchUnreadable(_) => "restored-file-unreadable",
            Self::IntegrityFailed(_) => "integrity-check-failed",
            Self::ForeignStore(_) => "foreign-store",
            Self::StoreBeforeSquashPoint(_) => "store_before_squash_point",
            Self::NamespaceAhead { .. } => "namespace-ahead",
            Self::FormatAhead { .. } => "format-ahead",
            Self::RunUnknown(_) => "run_unknown",
            Self::CopyAheadOfRemovals { .. } => "copy-ahead-of-removals",
            Self::RemovalsJournalMissing { .. } => "removals-journal-missing",
            Self::RemovalsJournalUnreadable(_) => "removals-journal-unreadable",
            Self::RemovalsOwnerMismatch(_) => "removals-owner-mismatch",
            Self::RemovalsHandlerRequired => "removals-handler-required",
            Self::ModuleRunning(_) => "module-running",
            Self::HostsMayBeAlive(_) => "hosts-may-be-alive",
            Self::HereUnreadable(_) | Self::PayerUnreadable(_) => "here_unreadable",
            Self::BackupWithoutStore(_) => "backup-without-store",
            Self::BackupDescriptionUnreadable(_) => "backup-description-unreadable",
            Self::UndoFolderUnknown(_) => "undo-folder-unknown",
            Self::UndoFolderUsed(_) => "undo-folder-used",
            Self::UndoFolderOutOfOrder(_) => "undo-folder-out-of-order",
            Self::UndoFolderIncomplete { .. } => "undo-folder-incomplete",
            Self::StoreIdMismatch { .. } => "store-id-mismatch",
            Self::InterruptedInstall(_) => "interrupted-install",
            Self::VerifyFailed(_) => "verify-failed",
            Self::PlaceFailed { .. } => "place-failed",
            Self::Io(_) => "io",
        }
    }
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Usage(detail) => write!(f, "{detail}"),
            Self::ScratchMissing(path) => write!(f, "{} does not exist or is not a file", path.display()),
            Self::ScratchIsLive(path) => write!(f, "{} is the live store itself", path.display()),
            Self::ScratchHasJournal(path) => write!(
                f,
                "{} exists beside the restored file; place only a plain SQLite file with no -wal, -shm or -journal",
                path.display()
            ),
            Self::NotSqlite(path) => write!(f, "{} is not a SQLite database", path.display()),
            Self::ScratchUnreadable(detail) => write!(f, "{detail}"),
            Self::IntegrityFailed(detail) => write!(f, "PRAGMA integrity_check reported: {detail}"),
            Self::ForeignStore(detail) => write!(f, "{detail}"),
            Self::StoreBeforeSquashPoint(detail) => write!(f, "{detail}"),
            Self::NamespaceAhead { namespace, recorded, chain } => write!(
                f,
                "namespace {namespace} is at version {recorded}, but this binary's chain ends at {chain}"
            ),
            Self::FormatAhead {
                name,
                recorded,
                readable,
            } => write!(
                f,
                "format {name} is at version {recorded}, but this binary reads up to {readable}"
            ),
            Self::RunUnknown(detail) => {
                write!(f, "the service didn't confirm this restore run: {detail}")
            }
            Self::CopyAheadOfRemovals { journal_seq, copy_seq } => write!(
                f,
                "the restored file has applied removal record {copy_seq}, but the live removals journal ends at record {journal_seq}; the journal beside the live store is older than the copy"
            ),
            Self::RemovalsJournalMissing { copy_seq, dir } => write!(
                f,
                "the restored file has applied removal records up to {copy_seq}, but {} has no removals/journal; restore the module's removals/ directory into it first",
                dir.display()
            ),
            Self::RemovalsJournalUnreadable(detail) => write!(f, "{detail}"),
            Self::RemovalsOwnerMismatch(detail) => write!(f, "{detail}"),
            Self::RemovalsHandlerRequired => write!(
                f,
                "the store keeps a removals journal, and this module has no way to replay it onto the copy"
            ),
            Self::ModuleRunning(detail) => write!(f, "the module holds its store; stop it first ({detail})"),
            Self::HostsMayBeAlive(detail) => f.write_str(detail),
            Self::HereUnreadable(detail) => write!(f, "the live store can't be read: {detail}"),
            Self::PayerUnreadable(detail) => write!(f, "{detail}"),
            Self::BackupWithoutStore(detail) | Self::BackupDescriptionUnreadable(detail) => {
                f.write_str(detail)
            }
            Self::UndoFolderUnknown(folder) => write!(
                f,
                "{} isn't the undo folder of a finished placement in this data directory",
                folder.display()
            ),
            Self::UndoFolderUsed(folder) => {
                write!(f, "the files of {} went back before", folder.display())
            }
            Self::UndoFolderOutOfOrder(folder) => write!(
                f,
                "the store here now isn't known to be the one that {} belongs to. If another \
                 restore came after that one, undo the later one first",
                folder.display()
            ),
            Self::UndoFolderIncomplete { folder, missing } => {
                write!(f, "{} no longer holds {missing}", folder.display())
            }
            Self::StoreIdMismatch {
                restored,
                live,
                source,
                dir,
            } => write!(
                f,
                "the restored file is store {restored}, but {source} names store {live}. \
                 If the live store is a fresh one this machine created after the loss, move \
                 {STORE_FILE} and {SIDECAR_FILE} out of {} and rerun. The restore command, given the \
                 folder of a whole backup, does that by itself",
                dir.display()
            ),
            Self::InterruptedInstall(detail) => write!(f, "{detail}"),
            Self::VerifyFailed(detail) => write!(f, "this build cannot open the restored copy: {detail}"),
            Self::PlaceFailed { detail, rolled_back: true } => {
                write!(f, "{detail}; the previous files are back in place")
            }
            Self::PlaceFailed { detail, rolled_back: false } => write!(
                f,
                "{detail}; putting the previous files back also failed, and the undo folder's {PLACING_FILE} file lets the next run finish that"
            ),
            Self::Io(detail) => write!(f, "{detail}"),
        }
    }
}

impl From<std::io::Error> for Refusal {
    fn from(error: std::io::Error) -> Self {
        Self::Io(error.to_string())
    }
}

/// The usage text, for `--help` and every usage refusal.
pub fn usage(binary: &str) -> String {
    format!(
        "Usage: {binary} {SUBCOMMAND} <restored-db> [--into <dir>]\n\
         Place a store Engram restored over this module's live store. Stop the module first.\n\
         --into defaults to the module's data directory. The previous files move to\n\
         <dir>/{UNDO_DIR}/<UTC stamp>/; store.high-water and everything else stay untouched."
    )
}

/// What the arguments after the subcommand ask for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Parsed {
    Help,
    Install(Request),
}

/// Parse the arguments after the subcommand. Nothing is read or written: an unknown
/// flag is refused before anything touches the disk.
pub fn parse(
    args: impl IntoIterator<Item = OsString>,
    default_dir: &Path,
) -> Result<Parsed, Refusal> {
    let collected: Vec<OsString> = args.into_iter().collect();
    if collected.iter().any(|arg| {
        let text = arg.to_string_lossy();
        text == "--help" || text == "-h"
    }) {
        return Ok(Parsed::Help);
    }
    let mut args = collected.into_iter();
    let mut scratch: Option<PathBuf> = None;
    let mut into: Option<PathBuf> = None;
    while let Some(arg) = args.next() {
        let text = arg.to_string_lossy().into_owned();
        if text == "--help" || text == "-h" {
            return Ok(Parsed::Help);
        } else if text == "--into" {
            let dir = args
                .next()
                .filter(|dir| !dir.is_empty())
                .ok_or_else(|| Refusal::Usage("--into needs a directory".into()))?;
            if into.replace(dir.into()).is_some() {
                return Err(Refusal::Usage("--into given twice".into()));
            }
        } else if let Some(dir) = text.strip_prefix("--into=") {
            if dir.is_empty() {
                return Err(Refusal::Usage("--into needs a directory".into()));
            }
            if into.replace(dir.into()).is_some() {
                return Err(Refusal::Usage("--into given twice".into()));
            }
        } else if text.starts_with('-') && text != "-" {
            return Err(Refusal::Usage(format!("unknown argument: {text}")));
        } else if scratch.replace(arg.into()).is_some() {
            return Err(Refusal::Usage("expected exactly one restored file".into()));
        }
    }
    let scratch = scratch.ok_or_else(|| Refusal::Usage("the restored file is required".into()))?;
    Ok(Parsed::Install(Request {
        scratch,
        into: into.unwrap_or_else(|| default_dir.to_path_buf()),
    }))
}

/// Run the subcommand with the arguments after its name and return the exit code:
/// 0 placed (or help), 1 refused or failed, 2 usage.
/// The callback lets the module verify the staged copy or prepare a backup-restore
/// marker. It runs under the lease before live files move.
pub fn command_with_marker(
    module: &Module<'_>,
    args: impl IntoIterator<Item = OsString>,
    marker: impl FnOnce(&Path) -> Result<Option<Vec<u8>>, Refusal>,
) -> i32 {
    let request = match parse(args, &module.default_dir) {
        Ok(Parsed::Help) => {
            cortexkit_cli_output::outln!("{}", usage(module.binary));
            return 0;
        }
        Ok(Parsed::Install(request)) => request,
        Err(refusal) => {
            cortexkit_cli_output::errln!("{}", refusal_line(module.binary, &refusal));
            cortexkit_cli_output::errln!("{}", usage(module.binary));
            cortexkit_cli_output::errln!(
                "Try '{} {} --help' for usage.",
                module.binary,
                SUBCOMMAND
            );
            return 2;
        }
    };
    match install_with_marker(module, &request, Fault::None, marker) {
        Ok(placed) => {
            cortexkit_cli_output::outln!(
                "{} {SUBCOMMAND}: placed {} as {}; the previous {} are in {}; {SIDECAR_FILE} was left in place, so the module's next start runs restore detection",
                module.binary,
                request.scratch.display(),
                placed.store.display(),
                if placed.moved.is_empty() {
                    "files (none existed)".to_string()
                } else {
                    placed.moved.join(", ")
                },
                placed.undo.display(),
            );
            if placed.closed_history {
                cortexkit_cli_output::outln!(
                    "{} {SUBCOMMAND}: the backup's {CLOSED_HISTORY} folder was placed with it",
                    module.binary
                );
            }
            if let Some(detail) = &placed.live_unreadable {
                cortexkit_cli_output::outln!(
                    "{} {SUBCOMMAND}: the live store could not be read ({detail}); its files are in {}",
                    module.binary,
                    placed.undo.display()
                );
            }
            0
        }
        Err(refusal) => {
            cortexkit_cli_output::errln!("{}", refusal_line(module.binary, &refusal));
            1
        }
    }
}

/// The single line a refusal prints.
pub fn refusal_line(binary: &str, refusal: &Refusal) -> String {
    format!(
        "{binary} {SUBCOMMAND}: refused: {}: {refusal}",
        refusal.code()
    )
}

/// What the restored file says about itself, read before anything else happens.
#[derive(Debug)]
struct Restored {
    /// The `(module_id, storage_namespace)` the store's owner row records, if any.
    owner: Option<(String, String)>,
    /// The high-water marker's store id, if the store has one.
    store_id: Option<String>,
}

/// Place `request.scratch` over the live store in `request.into`. See the module
/// documentation for the order of steps.
pub fn install_with_marker(
    module: &Module<'_>,
    request: &Request,
    fault: Fault,
    marker: impl FnOnce(&Path) -> Result<Option<Vec<u8>>, Refusal>,
) -> Result<Placed, Refusal> {
    let placed = run(
        module,
        request,
        None,
        &mut Seen::default(),
        fault,
        &progress::silent(),
        marker,
    )?;
    Ok(placed.expect("only a trial run places nothing"))
}

/// Take a whole backup into use: the store `request.scratch` with everything in `backup`.
///
/// | The live directory | What happens |
/// |---|---|
/// | The backup's own store, or none | The store is replaced, carrying any chats new to the backup |
/// | Another readable store | Everything goes to undo, but its chats are carried into the staged copy |
/// | Unreadable store | Refused, unless `backup.replace` |
///
/// The restored set never brings a `store.high-water`. Without one the next start knows that
/// nothing says how far the copy is behind, and raises every number that must not come twice.
///
/// `None` for a trial run (`backup.check`) that found nothing against it.
pub fn restore(
    module: &Module<'_>,
    request: &Request,
    backup: &Backup,
    seen: &mut Seen,
    fault: Fault,
    reporter: &progress::SharedReporter,
    marker: impl FnOnce(&Path) -> Result<Option<Vec<u8>>, Refusal>,
) -> Result<Option<Placed>, Refusal> {
    run(module, request, Some(backup), seen, fault, reporter, marker)
}

fn run(
    module: &Module<'_>,
    request: &Request,
    backup: Option<&Backup>,
    seen: &mut Seen,
    fault: Fault,
    reporter: &progress::SharedReporter,
    marker: impl FnOnce(&Path) -> Result<Option<Vec<u8>>, Refusal>,
) -> Result<Option<Placed>, Refusal> {
    let dir = &request.into;
    let live = dir.join(STORE_FILE);

    // The restored files on their own. Nothing here touches the live directory, so a
    // refusal leaves it exactly as it was, the lease file included.
    let restored = check_restored(module, &request.scratch, &live, reporter)?;
    if let Some(backup) = backup {
        if let (Some(payer), Some(companion)) = (&backup.payer, &module.payer) {
            check_companion(
                module,
                companion,
                payer,
                &dir.join(PAYER_DIR).join(PAYER_FILE),
                reporter,
            )?;
        }
        seen.comes_back = count_chats(module, open_read_only(&request.scratch), true);
    }

    // The lease key must be the one the module's own opener uses, and that is the
    // owner the store recorded: the daemon's descriptor names it. A store too old to
    // record one is leased the way the daemon would deliver it.
    let descriptor = descriptor(module, restored.owner.clone(), &live);
    // Held until this function returns, so the daemon cannot start the module on a
    // half-placed directory.
    let lease = take_lease(&descriptor)?;

    if let Some(check_placement) = module.check_placement {
        check_placement(dir)?;
    }
    if backup.is_some_and(|backup| backup.check) {
        placing::refuse_interrupted(dir)?;
    } else {
        placing::recover(module.binary, dir, None)?;
    }
    let mut found = look_at_live(module, &descriptor, dir)?;
    let scope = match backup {
        None => {
            refuse_another_store(&restored, &found, dir)?;
            Scope::default()
        }
        Some(backup) => {
            if let Some(detail) = &found.unreadable {
                seen.unreadable = true;
                if !backup.replace {
                    return Err(Refusal::HereUnreadable(detail.clone()));
                }
            } else {
                seen.here_now = Some(0);
            }
            let scope = scope(&restored, &found, backup, dir);
            seen.needs_bytes = Some(needs_bytes(module, request, backup, &scope)?);
            scope
        }
    };

    let caller_undo = backup.and_then(|backup| backup.undo_dir.as_deref());
    let had_undo_root = placing::present(&dir.join(UNDO_DIR));
    let undo = match caller_undo {
        Some(folder) => {
            validate_caller_undo(folder)?;
            validate_unused_undo(folder)?;
            folder.to_path_buf()
        }
        None => create_undo_dir(dir)?,
    };
    let staged = (|| {
        let incoming = undo.join(placing::INCOMING_DIR);
        create_private_dir(&incoming)?;
        // The journal that the copy is checked against is the one it will be placed with.
        let journal = if scope.removals || scope.whole {
            if let Some(from) = backup.and_then(|backup| backup.removals.as_ref()) {
                copy_tree(from, &incoming.join(REMOVALS_DIR), &[], reporter)?;
            }
            let beside = descriptor_at(&descriptor, &incoming.join("lease-of-the-check.db"));
            Some(take_lease(&beside)?)
        } else {
            None
        };
        let store = incoming.join(STORE_FILE);
        let journal = journal.as_ref().unwrap_or(&lease);
        stage(module, journal, &request.scratch, &store, dir, reporter)?;
        let mut payer_seq = None;
        if let Some(backup) = backup {
            // Counted again: the removals journal may have taken chats out of the copy.
            seen.comes_back = count_chats(module, open_read_only(&store), true);
            if let Some(from) = &backup.closed_history {
                stage_tree_with(&store, from, module.closed_history_local, reporter)?;
            }
            if let Some(from) = backup.payer.as_ref().filter(|_| scope.payer || scope.whole) {
                create_private_dir(&incoming.join(PAYER_DIR))?;
                copy_file(from, &incoming.join(PAYER_DIR).join(PAYER_FILE), reporter)?;
                sync_dir(&incoming.join(PAYER_DIR))?;
            }
            if let Some(companion) = module
                .payer
                .as_ref()
                .filter(|_| scope.whole || (scope.payer && backup.payer.is_some()))
            {
                let payer = incoming.join(PAYER_DIR);
                payer_seq = Some(payer_carry::staged_seq(&payer)?);
                let copied = payer_carry::stage(
                    &dir.join(PAYER_DIR),
                    &payer,
                    &incoming,
                    0,
                    Some(companion),
                    reporter,
                    &mut Vec::new(),
                )?;
                seen.needs_bytes = seen.needs_bytes.map(|n| n + copied);
            }
        }
        let mut bytes = marker(&store)?;
        if let (Some(backup), Some(carry)) = (backup, module.carry) {
            if found.store && found.unreadable.is_none() {
                let work = incoming.join("carry");
                create_private_dir(&work)?;
                let fallback_journal = backup.removals.as_deref().filter(|_| scope.removals);
                match stage_live(
                    module,
                    &descriptor,
                    &live,
                    &work,
                    fallback_journal,
                    reporter,
                ) {
                    Ok((live_copy, needed)) => {
                        let files = CarryFiles {
                            staged: &store,
                            live_copy: &live_copy,
                            live_dir: dir,
                            same_store: found.store_id.is_some()
                                && found.store_id == restored.store_id,
                            reporter,
                        };
                        let sealed = carry(&files, &mut bytes)?;
                        seen.needs_bytes = seen.needs_bytes.map(|n| n + needed + sealed);
                        for suffix in JOURNALS {
                            if placing::present(&with_suffix(&store, suffix)) {
                                return Err(Refusal::VerifyFailed(
                                    "the carry left a journal beside the staged store".into(),
                                ));
                            }
                        }
                        sync_file(&store)?;
                    }
                    Err(Refusal::HereUnreadable(detail)) if backup.replace => {
                        found.unreadable = Some(detail);
                        seen.here_now = None;
                        seen.unreadable = true;
                    }
                    Err(error) => return Err(error),
                }
                fs::remove_dir_all(&work)?;
            }
        }
        if let Some(bytes) = bytes {
            write_marker(&incoming, RESTORE_FROM_BACKUP, &bytes)?;
        }
        sync_dir(&incoming)?;
        if !backup.is_some_and(|backup| backup.check) {
            if let Some(confirm) = module.confirm {
                confirm()?;
            }
        }
        Ok((incoming, payer_seq))
    })();
    let (incoming, payer_seq) = match staged {
        Ok(staged) if !backup.is_some_and(|backup| backup.check) => staged,
        done => {
            if caller_undo.is_some() {
                placing::clean_incoming(&undo);
            } else if had_undo_root {
                let _ = fs::remove_dir_all(&undo);
                let _ = sync_dir(&dir.join(UNDO_DIR));
            } else {
                discard_undo_dir(dir, &undo);
            }
            return done.map(|_| None);
        }
    };
    // The live folders move only for restored ones: a backup without any leaves the files
    // that are here, which the restored rows may still name. Another store's all move.
    let leaving: Vec<&str> = placing::exchangeable()
        .filter(|name| {
            MOVED_ASIDE.contains(name)
                || scope.whole
                || (*name != SIDECAR_FILE && placing::present(&incoming.join(name)))
        })
        .collect();
    let mut plan = placing::Plan::new(dir, &leaving, &incoming, None);
    plan.payer_seq = payer_seq;
    plan.kept_for = found.id.map(|(id, _)| id).filter(|_| !scope.whole);
    if let Some(folder) = caller_undo {
        placing::write_caller(folder)?;
        // From here on the folder holds files again.
        match fs::remove_file(folder.join(placing::UNDONE_FILE)) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => return Err(error.into()),
            _ => sync_dir(folder)?,
        }
        placing::write_pointer(dir, folder)?;
    }
    let exchanged = placing::place(dir, &undo, &plan, fault);
    match &exchanged {
        Ok(())
        | Err(Refusal::PlaceFailed {
            rolled_back: true, ..
        }) => placing::clear_pointer(dir),
        Err(_) => {}
    }
    exchanged?;
    Ok(Some(placed(dir, undo, plan, found.unreadable)))
}

/// The size of everything that `run` copies for `scope`.
fn needs_bytes(
    module: &Module<'_>,
    request: &Request,
    backup: &Backup,
    scope: &Scope,
) -> std::io::Result<u64> {
    let size = |path: Option<&PathBuf>, leave: &[&str]| path.map_or(Ok(0), |p| tree_size(p, leave));
    Ok(fs::metadata(&request.scratch)?.len()
        + size(backup.closed_history.as_ref(), module.closed_history_local)?
        + size(
            backup
                .removals
                .as_ref()
                .filter(|_| scope.removals || scope.whole),
            &[],
        )?
        + size(
            backup.payer.as_ref().filter(|_| scope.payer || scope.whole),
            &[],
        )?)
}

/// The bytes in the files of `path`, a file or a folder, without the entries named in `leave`
/// at its top.
pub(crate) fn tree_size(path: &Path, leave: &[&str]) -> std::io::Result<u64> {
    let found = path.symlink_metadata()?;
    if !found.is_dir() {
        return Ok(found.len());
    }
    let mut bytes = 0;
    for entry in fs::read_dir(path)? {
        let entry = entry?;
        if !leave.iter().any(|name| entry.file_name() == *name) {
            bytes += tree_size(&entry.path(), &[])?;
        }
    }
    Ok(bytes)
}

/// Whether the exchange of the store files in `dir` stopped part-way and only the restore
/// command can settle it. The files may be missing then. A module that makes new ones instead
/// loses sight of the chats, and the command refuses to go on over them.
pub fn is_interrupted(dir: &Path) -> bool {
    if !placing::interrupted(dir).is_empty() {
        return true;
    }
    match placing::read_pointer(dir) {
        None => false,
        Some(Err(_)) => true,
        Some(Ok(external)) => {
            if placing::present(&external.join(PLACING_FILE)) {
                return true;
            }
            match fs::metadata(&external) {
                Ok(meta) if meta.is_dir() => false,
                Ok(_) => {
                    placing::note_lost_external(dir, &external, "is not a folder");
                    true
                }
                Err(error) => {
                    placing::note_lost_external(
                        dir,
                        &external,
                        &format!("cannot be read ({error})"),
                    );
                    true
                }
            }
        }
    }
}

fn placed(dir: &Path, undo: PathBuf, plan: placing::Plan, unreadable: Option<String>) -> Placed {
    Placed {
        store: dir.join(STORE_FILE),
        undo,
        closed_history: plan.placed.iter().any(|name| name == CLOSED_HISTORY),
        moved: plan.moved,
        stayed: plan.stayed,
        live_unreadable: unreadable,
    }
}

/// What `restore --undo` did.
#[derive(Debug)]
pub enum UndoOutcome {
    /// Earlier files are in place again, and what replaced them is in `Placed::undo`.
    Undone(Placed),
    /// A caller's undo folder held nothing that was exchanged (or already went back).
    Nothing,
}

/// Go back to the files that the undo folder `folder` of an earlier placement holds: they
/// change places with what is there now, which gets an undo folder of its own. For a module
/// that isn't well after a restore, so the copies themselves are not judged here.
///
/// The module may have converted the files in `dir` since. Read the payer store to keep
/// later billing rows, and allow the module to identify files that belong with the store.
pub fn undo(
    module: &Module<'_>,
    dir: &Path,
    folder: &Path,
    seen: &mut Seen,
    fault: Fault,
    reporter: &progress::SharedReporter,
) -> Result<UndoOutcome, Refusal> {
    let live = dir.join(STORE_FILE);
    if !dir.is_dir() {
        return Err(Refusal::UndoFolderUnknown(folder.into()));
    }
    let owner = read_live(&folder.join(STORE_FILE))
        .ok()
        .and_then(|(owner, _)| owner);
    let descriptor = descriptor(module, owner, &live);
    let _lease = take_lease(&descriptor)?;
    if let Some(check_placement) = module.check_placement {
        check_placement(dir)?;
    }
    if !placing::in_undo_root(dir, folder) {
        return undo_external(module, dir, folder, seen, fault, reporter);
    }

    let completed = placing::recover(module.binary, dir, None)?;
    let count = |path: &Path| match path.exists() {
        true => count_chats(module, open_read_only(path), false),
        false => Some(0),
    };
    // The run before this one was cut off right after its last rename: it is done.
    let done = completed.into_iter().find(|(_, plan)| {
        let Some(takes) = plan.takes_back.as_deref() else {
            return false;
        };
        if Path::new(takes).is_absolute() {
            Path::new(takes) == folder
        } else {
            folder
                .file_name()
                .is_some_and(|name| name == OsStr::new(takes))
        }
    });
    if let Some((own, plan)) = done {
        seen.comes_back = count(&folder.join(STORE_FILE));
        seen.here_now = None;
        seen.needs_bytes = Some(0);
        return Ok(UndoOutcome::Undone(placed(dir, own, plan, None)));
    }
    let earlier = placing::finished(dir, folder)?;
    let kept_for = kept_for_of_undo(module, dir, folder, &earlier)?;
    seen.comes_back = count(&folder.join(STORE_FILE));
    seen.here_now = None;
    let name = folder.file_name().expect("checked above").to_string_lossy();
    let mut plan = undo_plan(module, dir, folder, &earlier, name.into_owned())?;
    plan.payer_seq = prepare_undo(module, dir, folder, &earlier, seen, reporter)?;
    plan.kept_for = kept_for;
    let undo = create_undo_dir(dir)?;
    placing::place_undo(dir, &undo, &plan, fault, module.undo_files)?;
    placing::clear_pointer(dir);
    Ok(UndoOutcome::Undone(placed(dir, undo, plan, None)))
}

fn undo_plan(
    module: &Module<'_>,
    dir: &Path,
    folder: &Path,
    earlier: &placing::Plan,
    takes_back: String,
) -> Result<placing::Plan, Refusal> {
    let leaving: Vec<&str> = earlier.names.iter().map(String::as_str).collect();
    let mut plan = placing::Plan::new(dir, &leaving, folder, Some(takes_back));
    let mut selection = UndoSelection::default();
    if let Some(select) = module
        .undo_files
        .filter(|_| placing::present(&dir.join(STORE_FILE)))
    {
        // A broken store is itself a reason to undo. Without reliable records, leave its
        // additional files alone. Read with the WAL so recent writes are not missed.
        match here_store::open(&dir.join(STORE_FILE)) {
            Ok(live) => select(dir, UndoPhase::Select(&live.db, &mut selection))?,
            Err(reason) => selection.stayed.push(Stayed {
                name: "Additional files".into(),
                reason: format!("the leaving store could not be read ({reason})"),
            }),
        }
    }
    plan.add_undo_files(dir, folder, earlier, selection)?;
    Ok(plan)
}

fn prepare_undo(
    module: &Module<'_>,
    dir: &Path,
    folder: &Path,
    earlier: &placing::Plan,
    seen: &mut Seen,
    reporter: &progress::SharedReporter,
) -> Result<Option<i64>, Refusal> {
    let staged = payer_carry::stage_undo(dir, folder, earlier, reporter);
    if let Some(confirm) = module.confirm {
        if let Err(error) = confirm() {
            if let Some(staged) = staged {
                staged.discard();
            }
            return Err(error);
        }
    }
    seen.needs_bytes = Some(staged.as_ref().map_or(0, |staged| staged.bytes));
    Ok(staged.and_then(|staged| staged.payer_seq))
}

/// Refuse when another store may have taken this store's place and companion files
/// would stay behind, without opening the store file in `dir`.
fn kept_for_of_undo(
    module: &Module<'_>,
    dir: &Path,
    folder: &Path,
    earlier: &placing::Plan,
) -> Result<Option<String>, Refusal> {
    let mut kept_for = earlier.kept_for.clone();
    if earlier.keeps_some() {
        kept_for = kept_for.or_else(|| {
            read_live(&folder.join(STORE_FILE))
                .ok()
                .and_then(|(_, id)| id)
        });
        let here = match crate::sidecar::read(&dir.join(SIDECAR_FILE), module.high_water_module_id)
        {
            Ok(crate::sidecar::Found::Usable(body)) => Some(body.store_uuid),
            _ => None,
        };
        if kept_for.is_none() || here != kept_for {
            return Err(Refusal::UndoFolderOutOfOrder(folder.into()));
        }
    }
    Ok(kept_for)
}

/// Go back to a caller-named undo folder, which lies outside `restore-undo/`. Handles
/// the folder in any state a power cut can leave it in.
fn undo_external(
    module: &Module<'_>,
    dir: &Path,
    folder: &Path,
    seen: &mut Seen,
    fault: Fault,
    reporter: &progress::SharedReporter,
) -> Result<UndoOutcome, Refusal> {
    // Other interrupted exchanges settle under the lease; `folder` is read below in
    // the exact state the cut left it in.
    let completed = placing::recover(module.binary, dir, Some(folder))?;
    let meta =
        fs::symlink_metadata(folder).map_err(|_| Refusal::UndoFolderUnknown(folder.into()))?;
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return Err(Refusal::UndoFolderUnknown(folder.into()));
    }
    let count = |path: &Path| match path.exists() {
        true => count_chats(module, open_read_only(path), false),
        false => Some(0),
    };
    // An undo of this folder was cut off right after its last rename: it is done.
    let done = completed.into_iter().find(|(_, plan)| {
        plan.takes_back
            .as_deref()
            .is_some_and(|takes| placing::same_path(Path::new(takes), folder))
    });
    if let Some((own, plan)) = done {
        seen.comes_back = count(&dir.join(STORE_FILE));
        seen.here_now = None;
        seen.needs_bytes = Some(0);
        return Ok(UndoOutcome::Undone(placed(dir, own, plan, None)));
    }

    if placing::present(&folder.join(PLACING_FILE)) {
        let plan = placing::read(&folder.join(PLACING_FILE))?;
        if plan.takes_back.is_some() {
            return Err(Refusal::UndoFolderUnknown(folder.into()));
        }
        plan.check_paths(dir, folder)?;
        if !plan.complete(folder) {
            // Half exchanged: put back what moved and answer as an undo.
            placing::put_back(dir, folder, &plan)?;
            placing::clean_incoming(folder);
            placing::mark_caller_undone(folder, &plan)?;
            placing::clear_pointer_for(dir, folder);
            seen.comes_back = None;
            seen.here_now = None;
            seen.needs_bytes = Some(0);
            return Ok(UndoOutcome::Undone(Placed {
                store: dir.join(STORE_FILE),
                undo: folder.to_path_buf(),
                moved: Vec::new(),
                stayed: Vec::new(),
                closed_history: false,
                live_unreadable: None,
            }));
        }
        placing::finish(folder, &plan);
    }

    if folder.join(placing::PLACED_FILE).is_file() {
        let earlier = placing::finished_external(folder)?;
        let kept_for = kept_for_of_undo(module, dir, folder, &earlier)?;
        seen.comes_back = count(&folder.join(STORE_FILE));
        seen.here_now = None;
        let takes_back = std::path::absolute(folder)
            .map(|path| path.to_string_lossy().into_owned())
            .unwrap_or_else(|_| folder.to_string_lossy().into_owned());
        let mut plan = undo_plan(module, dir, folder, &earlier, takes_back)?;
        plan.payer_seq = prepare_undo(module, dir, folder, &earlier, seen, reporter)?;
        plan.kept_for = kept_for;
        let own = placing::is_caller_undo(folder);
        let undo = if own {
            placing::taken_back(folder)?
        } else {
            create_undo_dir(dir)?
        };
        if own {
            // It lies outside the data folder, where a start wouldn't find a cut-off undo.
            placing::write_pointer(dir, &undo)?;
        }
        let exchanged = placing::place_undo(dir, &undo, &plan, fault, module.undo_files);
        match &exchanged {
            Ok(())
            | Err(Refusal::PlaceFailed {
                rolled_back: true, ..
            }) => {
                placing::clear_pointer_for(dir, folder);
                placing::clear_pointer_for(dir, &undo);
            }
            Err(_) => {}
        }
        exchanged?;
        return Ok(UndoOutcome::Undone(placed(dir, undo, plan, None)));
    }

    // Nothing is in exchange: an empty folder, only `incoming`, or already undone.
    // Only our own marker and staging names may be present.
    for entry in fs::read_dir(folder)? {
        let name = entry?.file_name();
        if name != OsStr::new(placing::INCOMING_DIR) && !placing::is_left_over(&name) {
            return Err(Refusal::UndoFolderUnknown(folder.into()));
        }
    }
    placing::clean_incoming(folder);
    placing::clear_pointer_for(dir, folder);
    seen.comes_back = None;
    seen.here_now = None;
    seen.needs_bytes = Some(0);
    Ok(UndoOutcome::Nothing)
}

/// A caller's undo folder must be an absolute path of a real directory, not of a link.
pub(crate) fn validate_caller_undo(path: &Path) -> Result<(), Refusal> {
    let unreadable = |why: String| {
        Refusal::BackupDescriptionUnreadable(format!("the undo folder {} {why}", path.display()))
    };
    if !path.is_absolute() {
        return Err(unreadable("is not an absolute path".into()));
    }
    let meta = fs::symlink_metadata(path)
        .map_err(|error| unreadable(format!("cannot be read: {error}")))?;
    if meta.file_type().is_symlink() {
        return Err(unreadable("is a link".into()));
    }
    if !meta.is_dir() {
        return Err(unreadable("is not a folder".into()));
    }
    Ok(())
}

/// A caller's undo folder must hold no files that a placement replaced. After an undo the
/// same folder is named again for the next try, so what that undo left there is no reason to
/// refuse.
fn validate_unused_undo(path: &Path) -> Result<(), Refusal> {
    let unreadable = |why: String| {
        Refusal::BackupDescriptionUnreadable(format!("the undo folder {} {why}", path.display()))
    };
    let failed = |error: std::io::Error| unreadable(format!("cannot be read: {error}"));
    for entry in fs::read_dir(path).map_err(failed)? {
        let name = entry.map_err(failed)?.file_name();
        if !placing::is_left_over(&name) {
            return Err(unreadable("is not empty".into()));
        }
    }
    Ok(())
}

fn descriptor(
    module: &Module<'_>,
    owner: Option<(String, String)>,
    store: &Path,
) -> StorageDescriptor {
    let (module_id, storage_namespace) =
        owner.unwrap_or_else(|| (module.module_id.into(), module.default_namespace.into()));
    StorageDescriptor {
        module_id,
        storage_namespace,
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: store.to_string_lossy().into_owned(),
        },
    }
}

fn descriptor_at(descriptor: &StorageDescriptor, store: &Path) -> StorageDescriptor {
    StorageDescriptor {
        backend: StorageBackend::Sqlite {
            path: store.to_string_lossy().into_owned(),
        },
        ..descriptor.clone()
    }
}

fn take_lease(descriptor: &StorageDescriptor) -> Result<StoreLease, Refusal> {
    match acquire_store_lease(descriptor) {
        Ok(lease) => Ok(lease),
        Err(StoreError::Lease(error)) => Err(Refusal::ModuleRunning(error.to_string())),
        Err(error) => Err(Refusal::Io(format!("take the store lease: {error}"))),
    }
}

/// The chats of a store, `None` when it can't be read or the module doesn't count them.
fn count_chats(
    module: &Module<'_>,
    conn: rusqlite::Result<Connection>,
    from_backup: bool,
) -> Option<u64> {
    let count = module.chats?;
    count(&conn.ok()?, from_backup).ok()
}

/// How much of the live directory a backup takes the place of.
#[derive(Debug, Default)]
struct Scope {
    /// Everything of another store.
    whole: bool,
    /// The removals journal comes from the backup, since there is none.
    removals: bool,
    /// So does the payer store, since there is no store at all.
    payer: bool,
}

/// Decide by the table of [`restore`].
fn scope(restored: &Restored, found: &Found, backup: &Backup, dir: &Path) -> Scope {
    let another = match (&restored.store_id, &found.id) {
        (Some(restored), Some((live, _))) => restored != live,
        (None, Some(_)) => true,
        // A store that never recorded an id, or that can't be read, isn't known to be the
        // backup's own.
        (_, None) => found.store,
    };
    if another || found.unreadable.is_some() {
        return Scope {
            whole: true,
            ..Scope::default()
        };
    }
    let journal = dir.join(REMOVALS_DIR).join("journal");
    Scope {
        whole: false,
        removals: backup.removals.is_some() && !placing::present(&journal),
        payer: !found.store,
    }
}

/// Copy the restored folder `from` beside the staged store copy `incoming`, so that it is
/// placed together with it as [`CLOSED_HISTORY`]. `skip` names folders at its top that
/// belong to the computer they were written on. Called by the module while it checks the
/// staged copy, before anything in the live directory moves.
pub fn stage_tree(incoming: &Path, from: &Path, skip: &[&str]) -> Result<(), Refusal> {
    stage_tree_with(incoming, from, skip, &progress::silent())
}

fn stage_tree_with(
    incoming: &Path,
    from: &Path,
    skip: &[&str],
    reporter: &progress::SharedReporter,
) -> Result<(), Refusal> {
    copy_tree(
        from,
        &incoming.with_file_name(CLOSED_HISTORY),
        skip,
        reporter,
    )
}

/// Copy the folder `from` to `root`, durably, reporting one `bytes` phase for the tree.
///
/// Modes are not taken over: a restored folder has the mode of whatever wrote it, and
/// these files are the owner's alone.
pub fn copy_tree(
    from: &Path,
    root: &Path,
    skip: &[&str],
    reporter: &progress::SharedReporter,
) -> Result<(), Refusal> {
    let failed = |error: std::io::Error| Refusal::Io(format!("copy {}: {error}", from.display()));
    let total = tree_size(from, skip).map_err(failed)?;
    progress::lock(reporter).begin(progress::BYTES, Some(total));
    let mut copied = 0u64;
    let mut folders = vec![(from.to_path_buf(), root.to_path_buf())];
    while let Some((from_dir, to_dir)) = folders.pop() {
        create_private_dir(&to_dir).map_err(failed)?;
        for entry in fs::read_dir(&from_dir).map_err(failed)? {
            let entry = entry.map_err(failed)?;
            let (name, kind) = (entry.file_name(), entry.file_type().map_err(failed)?);
            if from_dir == from && skip.iter().any(|skipped| name == *skipped) {
                continue;
            }
            let to = to_dir.join(&name);
            if kind.is_dir() {
                folders.push((entry.path(), to));
            } else if kind.is_file() {
                let size = entry.metadata().map_err(failed)?.len();
                copy_into(&entry.path(), &to, copied, reporter)?;
                copied += size;
                progress::lock(reporter).report(copied);
            } else {
                return Err(Refusal::Io(format!(
                    "{} is neither a file nor a folder",
                    entry.path().display()
                )));
            }
        }
        sync_dir(&to_dir).map_err(failed)?;
    }
    Ok(())
}

/// Copy a standalone restored file as its own `bytes` phase, for its owner alone,
/// and flush it.
pub fn copy_file(
    from: &Path,
    to: &Path,
    reporter: &progress::SharedReporter,
) -> Result<(), Refusal> {
    let failed = |error: std::io::Error| Refusal::Io(format!("copy {}: {error}", from.display()));
    let total = fs::metadata(from).map_err(failed)?.len();
    progress::lock(reporter).begin(progress::BYTES, Some(total));
    copy_into(from, to, 0, reporter)
}

fn copy_into(
    from: &Path,
    to: &Path,
    base: u64,
    reporter: &progress::SharedReporter,
) -> Result<(), Refusal> {
    let failed = |error: std::io::Error| Refusal::Io(format!("copy {}: {error}", from.display()));
    let total = fs::metadata(from).map_err(failed)?.len();
    progress::copy_bytes(from, to, total, &|done| {
        progress::lock(reporter).report(base + done)
    })
    .map_err(failed)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(to, fs::Permissions::from_mode(0o600)).map_err(failed)?;
    }
    #[cfg(windows)]
    broca_owner_only::repair(to).map_err(failed)?;
    sync_file(to)
}

fn write_marker(dir: &Path, name: &str, bytes: &[u8]) -> std::io::Result<()> {
    let temporary = dir.join(format!(".{name}.tmp"));
    #[cfg(unix)]
    let mut options = fs::OpenOptions::new();
    #[cfg(windows)]
    let mut options = broca_owner_only::OpenOptions::new();
    let mut file = options.write(true).create_new(true).open(&temporary)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    fs::rename(temporary, dir.join(name))?;
    sync_dir(dir)
}

/// Copy the restored file to `incoming`, replay the removals journal beside `lease`'s store
/// onto it when the module keeps one, then migrate and verify the copy. It is closed and
/// fsynced when this returns successfully. Nothing in the live directory has moved yet, so a
/// refusal here (a failed replay included) leaves the live store in place.
fn stage(
    module: &Module<'_>,
    lease: &StoreLease,
    scratch: &Path,
    incoming: &Path,
    dir: &Path,
    reporter: &progress::SharedReporter,
) -> Result<(), Refusal> {
    let failed = |e: std::io::Error| Refusal::Io(format!("copy the restored file: {e}"));
    let size = fs::metadata(scratch).map_err(failed)?.len();
    progress::lock(reporter).begin(progress::BYTES, Some(size));
    progress::copy_bytes(scratch, incoming, size, &|done| {
        progress::lock(reporter).report(done)
    })
    .map_err(failed)?;
    // CopyFile can copy the source ACL too; the private undo directory protects the
    // copy until its own DACL is narrowed, before it can become the live store.
    #[cfg(windows)]
    broca_owner_only::repair(incoming)?;
    sync_file(incoming)?;
    migrate_copy(module, lease, incoming, dir, reporter)
}

fn migrate_copy(
    module: &Module<'_>,
    lease: &StoreLease,
    incoming: &Path,
    dir: &Path,
    reporter: &progress::SharedReporter,
) -> Result<(), Refusal> {
    // The replay runs inside the open, against the copy only: never on the file Engram
    // produced (it was copied above) and never through the module's normal open, whose
    // high-water check would rewrite `store.high-water`. It runs before the module's
    // migrations, so a module's replay must accept a copy whose schema is older than
    // this build's.
    let opened = match module.removals {
        Some(handler) => {
            lease.open_scratch_with_removals(incoming, SqliteOpenOptions::default(), handler)
        }
        None => lease.open_scratch(incoming, SqliteOpenOptions::default()),
    };
    let store = opened.map_err(|error| open_refusal(error, dir))?;
    let store = Arc::new(store);
    progress::store_phase(&store, reporter, || {
        (module.migrate)(Arc::clone(&store)).map_err(|error| match error {
            VerifyError::Ahead {
                namespace,
                recorded,
                chain,
            } => Refusal::NamespaceAhead {
                namespace,
                recorded,
                chain,
            },
            VerifyError::Other(detail) => Refusal::VerifyFailed(detail),
        })
    })?;
    let problems = progress::store_phase(&store, reporter, || {
        store.with_conn(integrity_problems).map_err(|e| {
            Refusal::VerifyFailed(format!("integrity check of the migrated copy: {e}"))
        })
    })?;
    if let Some(problems) = problems {
        return Err(Refusal::VerifyFailed(format!(
            "integrity check of the migrated copy: {problems}"
        )));
    }
    // The copy must be closed before it moves: closing checkpoints its WAL into the
    // main file and removes the -wal and -shm, so the file that is renamed into place
    // holds everything on its own.
    let store = Arc::try_unwrap(store)
        .map_err(|_| Refusal::VerifyFailed("the module's migrations kept the copy open".into()))?;
    drop(store);
    for suffix in JOURNALS {
        let journal = with_suffix(incoming, suffix);
        if journal.exists() {
            return Err(Refusal::VerifyFailed(format!(
                "{} was left beside the copy after it closed",
                journal.display()
            )));
        }
    }
    sync_file(incoming)?;
    Ok(())
}

/// A stopped writer may have left committed WAL frames or a rollback journal. Open
/// those on private copies, so even SQLite's recovery or SHM writes can't change live files.
fn stage_live(
    module: &Module<'_>,
    descriptor: &StorageDescriptor,
    live: &Path,
    work: &Path,
    fallback_journal: Option<&Path>,
    reporter: &progress::SharedReporter,
) -> Result<(PathBuf, u64), Refusal> {
    let unreadable = |error: rusqlite::Error| Refusal::HereUnreadable(error.to_string());
    let journals: Vec<_> = ["-wal", "-journal"]
        .into_iter()
        .map(|suffix| (suffix, with_suffix(live, suffix)))
        .filter(|(_, file)| placing::present(file))
        .collect();
    let raw = work.join("live-with-journals.db");
    let mut extra = 0;
    let mut source = if journals.is_empty() {
        open_read_only(live)
    } else {
        copy_file(live, &raw, reporter)?;
        extra += fs::metadata(&raw)?.len();
        for (suffix, file) in journals {
            copy_file(&file, &with_suffix(&raw, suffix), reporter)?;
            extra += fs::metadata(file)?.len();
        }
        let db = Connection::open(&raw).map_err(unreadable)?;
        cortexkit_store::prepare_sqlite_connection(&db)
            .map_err(|error| Refusal::HereUnreadable(error.to_string()))?;
        Ok(db)
    }
    .map_err(unreadable)?;
    if let Some(problems) =
        progress::conn_phase(&mut source, reporter, integrity_problems).map_err(unreadable)?
    {
        return Err(Refusal::HereUnreadable(problems));
    }
    let versions = namespace_versions(&source).map_err(unreadable)?;
    check_chains(&module.chains, &versions)?;
    if let Some(check) = module.check_versions {
        check(&versions)?;
    }
    let copy = work.join("live.db");
    let mut target = Connection::open(&copy)
        .map_err(|error| Refusal::Io(format!("create the live snapshot: {error}")))?;
    cortexkit_store::prepare_sqlite_connection(&target)
        .map_err(|error| Refusal::Io(format!("create the live snapshot: {error}")))?;
    let backup = rusqlite::backup::Backup::new(&source, &mut target).map_err(unreadable)?;
    backup
        .run_to_completion(128, std::time::Duration::from_millis(1), None)
        .map_err(|error| Refusal::VerifyFailed(format!("snapshot the live store: {error}")))?;
    drop(backup);
    drop(target);
    drop(source);
    let live_journal = live.with_file_name(REMOVALS_DIR);
    let journal = if placing::present(&live_journal.join("journal")) {
        Some(live_journal.as_path())
    } else {
        fallback_journal
    };
    if let Some(journal) = journal.filter(|_| module.removals.is_some()) {
        extra += tree_size(journal, &[])?;
        copy_tree(journal, &work.join(REMOVALS_DIR), &[], reporter)?;
    }
    let lease = take_lease(&descriptor_at(
        descriptor,
        &work.join("lease-of-the-live-copy.db"),
    ))?;
    migrate_copy(module, &lease, &copy, work, reporter)?;
    if let Some(chats) = module.chats {
        chats(&open_read_only(&copy).map_err(unreadable)?, false).map_err(unreadable)?;
    }
    let size = fs::metadata(&copy)?.len();
    Ok((copy, size + extra))
}

/// The refusal for a failed open of the copy. Every removals-journal error has its own
/// code, so an operator can tell a journal problem from a copy this build cannot read.
/// An error from the module's replay itself arrives as [`StoreError::Backend`] and is
/// `verify-failed`, like any other failure to open the copy.
fn open_refusal(error: StoreError, dir: &Path) -> Refusal {
    match error {
        StoreError::OwnershipMismatch { .. } => Refusal::ForeignStore(error.to_string()),
        StoreError::RemovalsBehindStore {
            journal_seq,
            store_seq,
        } => Refusal::CopyAheadOfRemovals {
            journal_seq,
            copy_seq: store_seq,
        },
        StoreError::RemovalsMissing { store_seq } => Refusal::RemovalsJournalMissing {
            copy_seq: store_seq,
            dir: dir.to_path_buf(),
        },
        StoreError::RemovalsUnreadable { detail } => Refusal::RemovalsJournalUnreadable(detail),
        StoreError::RemovalsOwnerMismatch { .. } => {
            Refusal::RemovalsOwnerMismatch(error.to_string())
        }
        StoreError::RemovalsHandlerRequired => Refusal::RemovalsHandlerRequired,
        // Full storage and damage are still verification failures. Any other error,
        // including a variant a later cortexkit-store adds, also prevents placement.
        other => Refusal::VerifyFailed(format!("open the copy: {other}")),
    }
}

/// Create `restore-undo/<UTC stamp>/`, owner-only, with a numeric suffix if two
/// installs land in the same second.
fn create_undo_dir(dir: &Path) -> Result<PathBuf, Refusal> {
    let root = dir.join(UNDO_DIR);
    if !root.is_dir() {
        create_private_dir(&root)?;
        sync_dir(dir)?;
    }
    #[cfg(windows)]
    broca_owner_only::repair(&root)?;
    let stamp = utc_stamp(std::time::SystemTime::now());
    for attempt in 0u32.. {
        let name = if attempt == 0 {
            stamp.clone()
        } else {
            format!("{stamp}-{attempt}")
        };
        let undo = root.join(name);
        match create_private_dir(&undo) {
            Ok(()) => {
                sync_dir(&root)?;
                return Ok(undo);
            }
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error.into()),
        }
    }
    unreachable!("an unbounded range always yields")
}

fn create_private_dir(path: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        fs::DirBuilder::new().mode(0o700).create(path)
    }
    #[cfg(windows)]
    broca_owner_only::create_dir(path)
}

/// Remove an undo folder nothing was moved into, and `restore-undo/` with it when it
/// is empty, so a refused install leaves no trace.
fn discard_undo_dir(dir: &Path, undo: &Path) {
    let _ = fs::remove_dir_all(undo);
    let root = dir.join(UNDO_DIR);
    if fs::remove_dir(&root).is_ok() {
        let _ = sync_dir(dir);
    } else {
        let _ = sync_dir(&root);
    }
}

/// `YYYYMMDDTHHMMSSZ` for `time`.
pub fn utc_stamp(time: std::time::SystemTime) -> String {
    let secs = time
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let (days, rem) = ((secs / 86_400) as i64, secs % 86_400);
    // Howard Hinnant's days-to-civil conversion for the proleptic Gregorian calendar.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}{month:02}{day:02}T{:02}{:02}{:02}Z",
        rem / 3_600,
        rem % 3_600 / 60,
        rem % 60
    )
}

fn with_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(suffix);
    PathBuf::from(name)
}

fn sync_file(path: &Path) -> Result<(), Refusal> {
    let mut options = fs::OpenOptions::new();
    options.read(true);
    // FlushFileBuffers requires a writable handle on Windows.
    #[cfg(windows)]
    options.write(true);
    options
        .open(path)
        .and_then(|file| file.sync_all())
        .map_err(|e| Refusal::Io(format!("fsync {}: {e}", path.display())))
}

#[cfg(unix)]
pub fn sync_dir(dir: &Path) -> std::io::Result<()> {
    fs::File::open(dir)?.sync_all()
}

#[cfg(windows)]
pub fn sync_dir(_dir: &Path) -> std::io::Result<()> {
    // Windows has no directory fsync. File sync_all flushes staged contents before
    // std::fs::rename atomically publishes them; the placing journal and undo copy
    // allow recovery of an interrupted install, but cannot guarantee that a rename
    // survives power loss as a Unix directory fsync does.
    Ok(())
}

/// Every check on the restored file that needs nothing but the file. It is opened
/// read-only and immutable: no journal exists beside it (that is checked first), so the
/// main file is all there is, and SQLite creates nothing next to it.
fn check_restored(
    module: &Module<'_>,
    scratch: &Path,
    live: &Path,
    reporter: &progress::SharedReporter,
) -> Result<Restored, Refusal> {
    let (conn, versions) = open_restored(scratch, live, reporter)?;
    check_identity(module.identifying_namespaces, &versions)?;
    let unreadable = |e: rusqlite::Error| Refusal::ScratchUnreadable(e.to_string());
    let owner = read_owner(&conn).map_err(unreadable)?;
    if let Some((module_id, namespace)) = &owner {
        if module_id != module.module_id {
            return Err(Refusal::ForeignStore(format!(
                "the file's owner row names module {module_id:?} (namespace {namespace:?}), not {:?}",
                module.module_id
            )));
        }
    }
    if let Some(check) = module.check_versions {
        check(&versions)?;
    }
    check_chains(&module.chains, &versions)?;
    Ok(Restored {
        owner,
        store_id: read_store_id(&conn).map_err(unreadable)?,
    })
}

/// The same checks for another store of the module, which its next start would otherwise
/// refuse to open.
fn check_companion(
    module: &Module<'_>,
    companion: &Companion<'_>,
    restored: &Path,
    live: &Path,
    reporter: &progress::SharedReporter,
) -> Result<(), Refusal> {
    let (conn, versions) = open_restored(restored, live, reporter)?;
    check_identity(companion.identifying_namespaces, &versions)?;
    let owner = read_owner(&conn).map_err(|error| Refusal::ScratchUnreadable(error.to_string()))?;
    let expected = (module.module_id.to_owned(), companion.namespace.to_owned());
    if let Some(owner) = owner.filter(|owner| *owner != expected) {
        return Err(Refusal::ForeignStore(format!(
            "{} belongs to {owner:?}, not to {expected:?}",
            restored.display()
        )));
    }
    check_chains(&companion.chains, &versions)
}

/// Open a restored file and read which migrations it records.
fn open_restored(
    scratch: &Path,
    live: &Path,
    reporter: &progress::SharedReporter,
) -> Result<(Connection, Vec<(String, u32)>), Refusal> {
    let meta = fs::metadata(scratch).map_err(|_| Refusal::ScratchMissing(scratch.into()))?;
    if !meta.is_file() {
        return Err(Refusal::ScratchMissing(scratch.into()));
    }
    if same_file(scratch, live) {
        return Err(Refusal::ScratchIsLive(scratch.into()));
    }
    for suffix in JOURNALS {
        let journal = with_suffix(scratch, suffix);
        if journal.symlink_metadata().is_ok() {
            return Err(Refusal::ScratchHasJournal(journal));
        }
    }
    let mut header = [0u8; 16];
    let read = fs::File::open(scratch)
        .and_then(|mut file| std::io::Read::read_exact(&mut file, &mut header));
    if read.is_err() || &header != b"SQLite format 3\0" {
        return Err(Refusal::NotSqlite(scratch.into()));
    }
    let mut conn = open_read_only(scratch)
        .map_err(|e| Refusal::ScratchUnreadable(format!("open {}: {e}", scratch.display())))?;
    let unreadable = |e: rusqlite::Error| Refusal::ScratchUnreadable(e.to_string());
    // Damage bad enough to stop the check itself is reported as its result.
    match progress::conn_phase(&mut conn, reporter, integrity_problems) {
        Ok(None) => {}
        Ok(Some(problems)) => return Err(Refusal::IntegrityFailed(problems)),
        Err(error) => return Err(Refusal::IntegrityFailed(error.to_string())),
    }
    let versions = namespace_versions(&conn).map_err(unreadable)?;
    if versions.is_empty() {
        return Err(Refusal::ForeignStore(
            "the file records no migrations, so it is not a module store".into(),
        ));
    }
    Ok((conn, versions))
}

fn check_identity(identifying: &[&str], versions: &[(String, u32)]) -> Result<(), Refusal> {
    if identifying
        .iter()
        .any(|ns| versions.iter().any(|(recorded, _)| recorded == ns))
    {
        return Ok(());
    }
    Err(Refusal::ForeignStore(format!(
        "the file has none of this module's migration namespaces ({}); it records {}",
        identifying.join(", "),
        versions
            .iter()
            .map(|(ns, _)| ns.as_str())
            .collect::<Vec<_>>()
            .join(", ")
    )))
}

fn check_chains(chains: &[(String, u32)], versions: &[(String, u32)]) -> Result<(), Refusal> {
    for (namespace, recorded) in versions {
        if let Some((_, chain)) = chains.iter().find(|(known, _)| known == namespace) {
            if recorded > chain {
                return Err(Refusal::NamespaceAhead {
                    namespace: namespace.clone(),
                    recorded: *recorded,
                    chain: *chain,
                });
            }
        }
    }
    Ok(())
}

/// What the live directory holds.
struct Found {
    /// Whether there is a `store.db`, readable or not.
    store: bool,
    /// Why it couldn't be read, when it couldn't.
    unreadable: Option<String>,
    /// Identity from SQLite, not the sidecar (which may describe an earlier store).
    store_id: Option<String>,
    /// The live store's id, and where it was read.
    id: Option<(String, String)>,
}

/// Look at the live directory, under the lease.
///
/// The store id is `store.high-water`'s, read without changing it: that is the value the
/// module's next open compares the placed copy with. Only when there is no usable sidecar
/// is it the live store's own marker.
///
/// A live store that cannot be read does not stop the install. A damaged store is
/// what a restore is for, and its files are kept in the undo folder like any other.
fn look_at_live(
    module: &Module<'_>,
    descriptor: &StorageDescriptor,
    dir: &Path,
) -> Result<Found, Refusal> {
    let live_path = dir.join(STORE_FILE);
    let store = placing::present(&live_path);
    let mut unreadable = None;
    let live = if store {
        match read_live(&live_path) {
            Ok(live) => Some(live),
            Err(error) => {
                unreadable = Some(format!("{}: {error}", live_path.display()));
                None
            }
        }
    } else {
        None
    };
    if let Some((Some((module_id, namespace)), _)) = &live {
        if *module_id != descriptor.module_id || *namespace != descriptor.storage_namespace {
            return Err(Refusal::ForeignStore(format!(
                "the live store belongs to ({module_id:?}, {namespace:?}), the restored file to ({:?}, {:?})",
                descriptor.module_id, descriptor.storage_namespace
            )));
        }
    }
    let store_id = live.and_then(|(_, id)| id);
    let id = match crate::sidecar::read(&dir.join(SIDECAR_FILE), module.high_water_module_id) {
        Ok(crate::sidecar::Found::Usable(body)) => {
            Some((body.store_uuid, SIDECAR_FILE.to_string()))
        }
        _ => store_id
            .clone()
            .map(|id| (id, "the live store".to_string())),
    };
    Ok(Found {
        store,
        unreadable,
        store_id,
        id,
    })
}

/// Refuse a single file that is a copy of another store than the live one. A copy too old to
/// carry a store id is not compared.
fn refuse_another_store(restored: &Restored, found: &Found, dir: &Path) -> Result<(), Refusal> {
    match (&restored.store_id, &found.id) {
        (Some(restored), Some((live, source))) if restored != live => {
            Err(Refusal::StoreIdMismatch {
                restored: restored.clone(),
                live: live.clone(),
                source: source.clone(),
                dir: dir.to_path_buf(),
            })
        }
        _ => Ok(()),
    }
}

/// The live store's owner row and store id.
///
/// Read as immutable, so SQLite takes no lock and writes nothing, not even the `-shm`
/// a plain read-only open of a store with a `-wal` would rebuild. That ignores a
/// `-wal` the module left by stopping without a clean close, which is safe for the two
/// rows read here: both are written once, at the store's first open, and are in the
/// main file after its first checkpoint.
#[allow(clippy::type_complexity)]
fn read_live(path: &Path) -> rusqlite::Result<(Option<(String, String)>, Option<String>)> {
    let conn = open_read_only(path)?;
    Ok((read_owner(&conn)?, read_store_id(&conn)?))
}

/// Open `path` read-only and immutable: SQLite takes no locks, reads only the main
/// file, and creates and writes nothing beside it.
fn open_read_only(path: &Path) -> rusqlite::Result<Connection> {
    let uri = format!("file:{}?mode=ro&immutable=1", uri_path(path));
    Connection::open_with_flags(
        uri,
        OpenFlags::SQLITE_OPEN_READ_ONLY
            | OpenFlags::SQLITE_OPEN_URI
            | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
}

/// `path` as the path part of a SQLite `file:` URI: absolute, with every byte outside
/// the unreserved set and `/` percent-encoded, so `?`, `#` and `%` in a name stay part
/// of it.
fn uri_path(path: &Path) -> String {
    let absolute = std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf());
    #[cfg(windows)]
    let absolute = {
        // SQLite URIs use forward slashes, including for drive and UNC paths.
        // Canonicalized paths can carry a Win32 verbatim prefix SQLite cannot use.
        let path = absolute.to_string_lossy().replace('\\', "/");
        let path = if let Some(unc) = path.strip_prefix("//?/UNC/") {
            format!("//{unc}")
        } else {
            path.strip_prefix("//?/").unwrap_or(&path).to_owned()
        };
        PathBuf::from(if path.starts_with('/') {
            path
        } else {
            format!("/{path}")
        })
    };
    let mut out = String::new();
    for &byte in absolute.as_os_str().as_encoded_bytes() {
        if byte.is_ascii_alphanumeric() || b"/-._~".contains(&byte) {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

/// `None` when `PRAGMA integrity_check` reports `ok`, otherwise its first lines.
fn integrity_problems(conn: &Connection) -> rusqlite::Result<Option<String>> {
    let mut statement = conn.prepare("PRAGMA integrity_check(20)")?;
    let lines: Vec<String> = statement
        .query_map([], |row| row.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    if lines.len() == 1 && lines[0] == "ok" {
        Ok(None)
    } else {
        Ok(Some(lines.join("; ")))
    }
}

fn table_exists(conn: &Connection, table: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = ?1)",
        [table],
        |row| row.get(0),
    )
}

/// Each migration namespace and its highest recorded version.
fn namespace_versions(conn: &Connection) -> rusqlite::Result<Vec<(String, u32)>> {
    if !table_exists(conn, "cortexkit_schema_version")? {
        return Ok(Vec::new());
    }
    let mut statement = conn.prepare(
        "SELECT namespace, MAX(version) FROM cortexkit_schema_version GROUP BY namespace ORDER BY namespace",
    )?;
    let rows = statement
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect();
    rows
}

/// The owner row cortexkit-store records on a store's first open.
fn read_owner(conn: &Connection) -> rusqlite::Result<Option<(String, String)>> {
    if !table_exists(conn, "cortexkit_owner")? {
        return Ok(None);
    }
    conn.query_row(
        "SELECT module_id, storage_namespace FROM cortexkit_owner WHERE id = 1",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )
    .optional()
}

/// The high-water marker's store id: set when the store first opened with a sidecar
/// and never changed, so a copy of the same store carries the same one.
fn read_store_id(conn: &Connection) -> rusqlite::Result<Option<String>> {
    if !table_exists(conn, "high_water_marker")? {
        return Ok(None);
    }
    conn.query_row(
        "SELECT store_uuid FROM high_water_marker WHERE id = 0",
        [],
        |row| row.get(0),
    )
    .optional()
}

/// Whether two paths name the same file (the same file identity, or the same path when
/// either does not exist).
fn same_file(a: &Path, b: &Path) -> bool {
    use crate::sidecar::FileId;
    match (FileId::of(a), FileId::of(b)) {
        (Ok(a), Ok(b)) => a == b,
        _ => std::path::absolute(a).ok() == std::path::absolute(b).ok(),
    }
}

#[cfg(test)]
mod platform_tests {
    use super::*;

    #[test]
    fn immutable_sqlite_uri_opens_unicode_and_uri_metacharacters() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("restored #100% café.db");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch("CREATE TABLE probe(value INTEGER); INSERT INTO probe VALUES (41);")
            .unwrap();
        drop(conn);
        let conn = open_read_only(&path).unwrap();
        assert_eq!(
            conn.query_row("SELECT value FROM probe", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            41
        );
        assert!(conn.execute("INSERT INTO probe VALUES (42)", []).is_err());
    }

    #[test]
    fn file_identity_recognizes_hard_links_but_not_replacement_files() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("store.db");
        let alias = root.path().join("alias.db");
        let incoming = root.path().join("incoming.db");
        fs::write(&path, b"old").unwrap();
        fs::hard_link(&path, &alias).unwrap();
        assert!(same_file(&path, &alias));
        fs::write(&incoming, b"new").unwrap();
        fs::rename(&incoming, &path).unwrap();
        assert!(!same_file(&path, &alias));
        assert_eq!(fs::read(&path).unwrap(), b"new");
        assert_eq!(fs::read(&alias).unwrap(), b"old");
    }

    #[cfg(windows)]
    #[test]
    fn undo_directories_and_placing_journal_have_owner_only_acls() {
        let root = tempfile::tempdir().unwrap();
        let undo = create_undo_dir(root.path()).unwrap();
        write_marker(&undo, PLACING_FILE, b"{}").unwrap();
        broca_owner_only::validate_inheritable_directory(root.path().join(UNDO_DIR)).unwrap();
        broca_owner_only::validate_inheritable_directory(&undo).unwrap();
        broca_owner_only::validate(undo.join(PLACING_FILE)).unwrap();
    }
}
