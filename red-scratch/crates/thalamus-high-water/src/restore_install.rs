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
//!    directory on Unix. A folder of files that belongs to the copy ([`stage_tree`])
//!    changes places in the same step, so the store and its files are both the
//!    restored ones or both the old ones. Windows flushes file contents but has no directory fsync;
//!    the undo copy and placing journal support recovery, not power-loss durability
//!    of directory entries.
//!
//! Taking the lease raises its epoch and creates the directory and lease file if
//! needed. The command can also repair an interrupted install before refusing the
//! new copy. A failure after the live files move attempts to put them back and
//! reports if that fails. An interrupted placement leaves a `PLACING` file in the
//! undo folder. After checking the restored file and taking the lease, the next run
//! uses that file to recover before comparing the new copy with the live store.
//!
//! The restore detection itself does not run here. It writes the sidecar, which this
//! command must not touch, so it runs on the module's next start.

use std::ffi::OsString;
use std::fmt;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use cortexkit_store::{
    acquire_store_lease, Isolation, Migration, RemovalsHandler, SqliteOpenOptions, SqliteStore,
    StorageBackend, StorageDescriptor, StoreError, StoreLease,
};
use rusqlite::{Connection, OpenFlags, OptionalExtension};

pub use crate::sidecar::FileId;
use crate::sidecar::SIDECAR_FILE;

/// The subcommand both binaries answer to.
pub const SUBCOMMAND: &str = "restore-install";
/// The live store's file name inside the data directory.
pub const STORE_FILE: &str = "store.db";
/// The folder, beside the live store, that holds each install's previous files.
pub const UNDO_DIR: &str = "restore-undo";
/// The verified copy's name inside its undo folder until it is renamed to `store.db`.
pub const INCOMING_FILE: &str = "incoming.db";
/// A module's explicit obligation to finish a backup restore before it serves.
pub const RESTORE_FROM_BACKUP: &str = "restore-from-backup";
const INCOMING_MARKER: &str = "incoming-restore-from-backup";
/// Present in an undo folder from just before the live files move until the copy is
/// in place. Finding it means an earlier install stopped part-way.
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
/// The restored folder's name inside its undo folder until it is in place.
const INCOMING_TREE: &str = "incoming-closed-history";
/// Present in an undo folder once a restored folder was staged there. With it, a missing
/// [`INCOMING_TREE`] means that the folder in the live directory is the restored one.
const TREE_STAGED: &str = "CLOSED-HISTORY-STAGED";

/// The journal files SQLite may keep beside a database. A restored file with any of
/// them beside it is not the plain file Engram produces, and its contents are not
/// the file's alone.
const JOURNALS: [&str; 3] = ["-wal", "-shm", "-journal"];

/// Checks the live data directory under the writer lease before placement starts.
pub type PlacementGuard = fn(&Path) -> Result<(), Refusal>;

/// Checks the restored file's recorded versions before it is copied or migrated.
pub type VersionGuard = fn(&[(String, u32)]) -> Result<(), Refusal>;

/// What a binary tells the command about its own store.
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

/// A test-only failure point between moving the live files aside and renaming the
/// copy into place. Production always passes [`Fault::None`].
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    None,
    /// Fail as a rename error would, so the moved files are put back.
    FailAfterUndo,
    /// Stop as a killed process would: nothing is put back.
    CrashAfterUndo,
    /// The same, once a restored folder is in place and before the copy is.
    CrashAfterTree,
    /// Fail as a rename error would at that point, so the moved files are put back.
    FailAfterTree,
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
    /// Why the live store could not be read, when it could not. Its files were moved
    /// into the undo folder like any other.
    pub live_unreadable: Option<String>,
    /// Whether a restored [`CLOSED_HISTORY`] folder was placed with the store.
    pub closed_history: bool,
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
            Self::CopyAheadOfRemovals { .. } => "copy-ahead-of-removals",
            Self::RemovalsJournalMissing { .. } => "removals-journal-missing",
            Self::RemovalsJournalUnreadable(_) => "removals-journal-unreadable",
            Self::RemovalsOwnerMismatch(_) => "removals-owner-mismatch",
            Self::RemovalsHandlerRequired => "removals-handler-required",
            Self::ModuleRunning(_) => "module-running",
            Self::HostsMayBeAlive(_) => "hosts-may-be-alive",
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
            Self::StoreIdMismatch {
                restored,
                live,
                source,
                dir,
            } => write!(
                f,
                "the restored file is store {restored}, but {source} names store {live}. \
                 If the live store is a fresh one this machine created after the loss, move \
                 {STORE_FILE} and {SIDECAR_FILE} out of {} and rerun",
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
            println!("{}", usage(module.binary));
            return 0;
        }
        Ok(Parsed::Install(request)) => request,
        Err(refusal) => {
            eprintln!("{}", refusal_line(module.binary, &refusal));
            eprintln!("{}", usage(module.binary));
            eprintln!("Try '{} {} --help' for usage.", module.binary, SUBCOMMAND);
            return 2;
        }
    };
    match install_with_marker(module, &request, Fault::None, marker) {
        Ok(placed) => {
            println!(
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
                println!(
                    "{} {SUBCOMMAND}: the backup's {CLOSED_HISTORY} folder was placed with it",
                    module.binary
                );
            }
            if let Some(detail) = &placed.live_unreadable {
                println!(
                    "{} {SUBCOMMAND}: the live store could not be read ({detail}); its files are in {}",
                    module.binary,
                    placed.undo.display()
                );
            }
            0
        }
        Err(refusal) => {
            eprintln!("{}", refusal_line(module.binary, &refusal));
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
    let dir = &request.into;
    let live = dir.join(STORE_FILE);

    // The restored file on its own. Nothing here touches the live directory, so a
    // refusal leaves it exactly as it was, the lease file included.
    let restored = check_restored(module, &request.scratch, &live)?;

    // The lease key must be the one the module's own opener uses, and that is the
    // owner the store recorded: the daemon's descriptor names it. A store too old to
    // record one is leased the way the daemon would deliver it.
    let (module_id, namespace) = restored
        .owner
        .clone()
        .unwrap_or_else(|| (module.module_id.into(), module.default_namespace.into()));
    let descriptor = StorageDescriptor {
        module_id,
        storage_namespace: namespace,
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: live.to_string_lossy().into_owned(),
        },
    };
    // Held until this function returns, so the daemon cannot start the module on a
    // half-placed directory.
    let lease = match acquire_store_lease(&descriptor) {
        Ok(lease) => lease,
        Err(StoreError::Lease(error)) => return Err(Refusal::ModuleRunning(error.to_string())),
        Err(error) => return Err(Refusal::Io(format!("take the store lease: {error}"))),
    };

    if let Some(check_placement) = module.check_placement {
        check_placement(dir)?;
    }
    recover_interrupted(module.binary, dir)?;
    let live_unreadable = check_live(module, &descriptor, &restored, dir)?;

    let undo = create_undo_dir(dir)?;
    let incoming = undo.join(INCOMING_FILE);
    let staged = stage(module, &lease, &request.scratch, &incoming, dir).and_then(|()| {
        if let Some(bytes) = marker(&incoming)? {
            write_marker(&undo, INCOMING_MARKER, &bytes)?;
        }
        Ok(())
    });
    if let Err(refusal) = staged {
        discard_undo_dir(dir, &undo);
        return Err(refusal);
    }
    let mut placed = place(dir, &undo, &incoming, fault)?;
    placed.live_unreadable = live_unreadable;
    Ok(placed)
}

/// Copy the restored folder `from` beside the staged store copy `incoming`, so that it is
/// placed together with it as [`CLOSED_HISTORY`]. `skip` names folders at its top that
/// belong to the computer they were written on. Called by the module while it checks the
/// staged copy, before anything in the live directory moves.
///
/// Modes are not taken over: a restored folder has the mode of whatever wrote it, and
/// these files are the owner's alone.
pub fn stage_tree(incoming: &Path, from: &Path, skip: &[&str]) -> Result<(), Refusal> {
    let undo = incoming.parent().expect("the copy is in its undo folder");
    let failed = |error: std::io::Error| Refusal::Io(format!("copy {}: {error}", from.display()));
    write_marker(undo, TREE_STAGED, b"")?;
    let root = undo.join(INCOMING_TREE);
    let mut folders = vec![(from.to_path_buf(), root)];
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
                fs::copy(entry.path(), &to).map_err(failed)?;
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    fs::set_permissions(&to, fs::Permissions::from_mode(0o600)).map_err(failed)?;
                }
                #[cfg(windows)]
                broca_owner_only::repair(&to).map_err(failed)?;
                sync_file(&to)?;
            } else {
                return Err(Refusal::Io(format!(
                    "{} is neither a file nor a folder",
                    entry.path().display()
                )));
            }
        }
        sync_dir(&to_dir).map_err(failed)?;
    }
    sync_dir(undo).map_err(failed)
}

fn write_marker(dir: &Path, name: &str, bytes: &[u8]) -> std::io::Result<()> {
    let temporary = dir.join(format!(".{name}.tmp"));
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temporary)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    fs::rename(temporary, dir.join(name))?;
    sync_dir(dir)
}

/// Copy the restored file to `incoming`, replay the live removals journal onto it when
/// the module keeps one, then migrate and verify the copy. It is closed and fsynced
/// when this returns successfully. Nothing in the live directory has moved yet, so a
/// refusal here (a failed replay included) leaves the live store in place.
fn stage(
    module: &Module<'_>,
    lease: &StoreLease,
    scratch: &Path,
    incoming: &Path,
    dir: &Path,
) -> Result<(), Refusal> {
    fs::copy(scratch, incoming).map_err(|e| Refusal::Io(format!("copy the restored file: {e}")))?;
    // CopyFile can copy the source ACL too; the private undo directory protects the
    // copy until its own DACL is narrowed, before it can become the live store.
    #[cfg(windows)]
    broca_owner_only::repair(incoming)?;
    sync_file(incoming)?;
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
    })?;
    let problems = store
        .with_conn(integrity_problems)
        .map_err(|e| Refusal::VerifyFailed(format!("integrity check of the migrated copy: {e}")))?;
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
        // `StoreError` is non-exhaustive. Every other failure, including a variant a
        // later cortexkit-store adds, refuses: the copy is never placed.
        other => Refusal::VerifyFailed(format!("open the copy: {other}")),
    }
}

/// Move the live files aside, rename the copy into place and fsync. Puts the moved
/// files back if any step fails.
fn place(dir: &Path, undo: &Path, incoming: &Path, fault: Fault) -> Result<Placed, Refusal> {
    // The live folder is moved only for a restored one: a backup without any leaves the
    // files that are here, which the restored rows may still name.
    let staged_tree = undo.join(INCOMING_TREE).is_dir();
    let present: Vec<&str> = MOVED_ASIDE
        .iter()
        .copied()
        .chain(staged_tree.then_some(CLOSED_HISTORY))
        .filter(|name| dir.join(name).symlink_metadata().is_ok())
        .collect();
    // Written before anything moves, so a crash in between is found by the next run.
    write_placing(undo, &present)?;
    let mut moved: Vec<&str> = Vec::new();
    let mut installed_marker = false;
    let mut installed_store = false;
    let mut installed_tree = false;
    let result = (|| -> Result<(), String> {
        for name in &present {
            fs::rename(dir.join(name), undo.join(name))
                .map_err(|e| format!("move {name} into {}: {e}", undo.display()))?;
            moved.push(name);
        }
        sync_dir(dir).map_err(|e| e.to_string())?;
        sync_dir(undo).map_err(|e| e.to_string())?;
        match fault {
            Fault::FailAfterUndo => return Err("injected failure after the undo move".into()),
            Fault::CrashAfterUndo => return Err(CRASHED.into()),
            Fault::None | Fault::CrashAfterTree | Fault::FailAfterTree => {}
        }
        if staged_tree {
            fs::rename(undo.join(INCOMING_TREE), dir.join(CLOSED_HISTORY))
                .map_err(|e| format!("rename the restored {CLOSED_HISTORY}: {e}"))?;
            installed_tree = true;
            sync_dir(undo).map_err(|e| e.to_string())?;
            sync_dir(dir).map_err(|e| e.to_string())?;
        }
        match fault {
            Fault::CrashAfterTree => return Err(CRASHED.into()),
            Fault::FailAfterTree => return Err("injected failure after the folder".into()),
            _ => {}
        }
        let staged_marker = undo.join(INCOMING_MARKER);
        if staged_marker.exists() {
            let bytes = fs::read(staged_marker).map_err(|e| e.to_string())?;
            installed_marker = true;
            // The new store's inode is already known on the staged file. Publish its
            // marker before the rename, so a visible new store never lacks its marker.
            write_marker(dir, RESTORE_FROM_BACKUP, &bytes).map_err(|e| e.to_string())?;
        }
        fs::rename(incoming, dir.join(STORE_FILE))
            .map_err(|e| format!("rename the copy to {STORE_FILE}: {e}"))?;
        installed_store = true;
        sync_dir(dir).map_err(|e| e.to_string())?;
        Ok(())
    })();
    match result {
        Ok(()) => {
            let _ = fs::remove_file(undo.join(PLACING_FILE));
            let _ = fs::remove_file(undo.join(INCOMING_MARKER));
            let _ = fs::remove_file(undo.join(TREE_STAGED));
            let _ = sync_dir(undo);
            Ok(Placed {
                store: dir.join(STORE_FILE),
                undo: undo.to_path_buf(),
                moved: present.iter().map(|name| name.to_string()).collect(),
                live_unreadable: None,
                closed_history: staged_tree,
            })
        }
        Err(detail) if detail == CRASHED => Err(Refusal::PlaceFailed {
            detail,
            rolled_back: false,
        }),
        Err(detail) => {
            if installed_store && fs::rename(dir.join(STORE_FILE), incoming).is_err() {
                return Err(Refusal::PlaceFailed {
                    detail,
                    rolled_back: false,
                });
            }
            if installed_tree
                && fs::rename(dir.join(CLOSED_HISTORY), undo.join(INCOMING_TREE)).is_err()
            {
                return Err(Refusal::PlaceFailed {
                    detail,
                    rolled_back: false,
                });
            }
            if installed_marker {
                let _ = fs::remove_file(dir.join(RESTORE_FROM_BACKUP));
                let _ = fs::remove_file(dir.join(format!(".{RESTORE_FROM_BACKUP}.tmp")));
            }
            let rolled_back = roll_back(dir, undo, &moved).is_ok();
            if rolled_back {
                discard_undo_dir(dir, undo);
            }
            Err(Refusal::PlaceFailed {
                detail,
                rolled_back,
            })
        }
    }
}

/// The detail of [`Fault::CrashAfterUndo`], which skips the rollback a real failure
/// would run.
const CRASHED: &str = "injected crash after the undo move";

/// Put the moved files back, last moved first.
fn roll_back(dir: &Path, undo: &Path, moved: &[&str]) -> std::io::Result<()> {
    for name in moved.iter().rev() {
        fs::rename(undo.join(name), dir.join(name))?;
    }
    sync_dir(dir)?;
    let _ = fs::remove_file(undo.join(INCOMING_FILE));
    fs::remove_file(undo.join(PLACING_FILE))?;
    sync_dir(undo)
}

/// Find an install that stopped between moving the live files and renaming the copy,
/// and finish putting the directory back. Runs under the lease.
///
/// The `PLACING` file lists the names that were going to move. A name still in the
/// undo folder and missing from the directory moved before the stop and is put back.
/// When the copy is gone and `store.db` exists, the rename happened and only the
/// `PLACING` file was left; the install completed.
fn recover_interrupted(binary: &str, dir: &Path) -> Result<(), Refusal> {
    let root = dir.join(UNDO_DIR);
    let Ok(entries) = fs::read_dir(&root) else {
        return Ok(());
    };
    let mut attempts: Vec<PathBuf> = entries
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| path.join(PLACING_FILE).exists())
        .collect();
    attempts.sort();
    for undo in attempts {
        let listed = fs::read_to_string(undo.join(PLACING_FILE))?;
        let names: Vec<&str> = listed.lines().filter(|line| !line.is_empty()).collect();
        if names
            .iter()
            .any(|name| !MOVED_ASIDE.contains(name) && *name != CLOSED_HISTORY)
        {
            return Err(Refusal::InterruptedInstall(format!(
                "{} lists files this command never moves; inspect it by hand",
                undo.join(PLACING_FILE).display()
            )));
        }
        let incoming = undo.join(INCOMING_FILE);
        if !incoming.exists() && dir.join(STORE_FILE).exists() {
            fs::remove_file(undo.join(PLACING_FILE))?;
            let _ = fs::remove_file(undo.join(TREE_STAGED));
            sync_dir(&undo)?;
            continue;
        }
        // A crash could have published the marker but not yet installed its file.
        // Remove only this attempt's marker, not an old one that had not moved yet.
        let staged_marker = undo.join(INCOMING_MARKER);
        let live_marker = dir.join(RESTORE_FROM_BACKUP);
        if let Ok(bytes) = fs::read(staged_marker) {
            if fs::read(&live_marker).ok().as_ref() == Some(&bytes) {
                fs::remove_file(&live_marker)?;
            }
            let _ = fs::remove_file(dir.join(format!(".{RESTORE_FROM_BACKUP}.tmp")));
        }
        // The restored folder was in place already: take it out before the old one returns.
        let (live_tree, staged_tree) = (dir.join(CLOSED_HISTORY), undo.join(INCOMING_TREE));
        if undo.join(TREE_STAGED).exists() && !staged_tree.exists() && live_tree.exists() {
            fs::rename(&live_tree, &staged_tree)?;
            sync_dir(dir)?;
            sync_dir(&undo)?;
        }
        let back: Vec<&str> = names
            .iter()
            .copied()
            .filter(|name| undo.join(name).symlink_metadata().is_ok())
            .collect();
        if let Some(clash) = back
            .iter()
            .find(|name| dir.join(name).symlink_metadata().is_ok())
        {
            return Err(Refusal::InterruptedInstall(format!(
                "an earlier install stopped part-way and {clash} now exists both in {} and in {}; \
                 something recreated it, so decide by hand which one to keep",
                dir.display(),
                undo.display()
            )));
        }
        for name in &back {
            fs::rename(undo.join(name), dir.join(name))?;
        }
        sync_dir(dir)?;
        let _ = fs::remove_file(&incoming);
        fs::remove_file(undo.join(PLACING_FILE))?;
        discard_undo_dir(dir, &undo);
        eprintln!(
            "{binary} {SUBCOMMAND}: an earlier install stopped part-way; put {} back from {}",
            if back.is_empty() {
                "nothing".to_string()
            } else {
                back.join(", ")
            },
            undo.display()
        );
    }
    Ok(())
}

fn write_placing(undo: &Path, names: &[&str]) -> Result<(), Refusal> {
    #[cfg(unix)]
    let mut file = fs::File::create(undo.join(PLACING_FILE))?;
    #[cfg(windows)]
    let mut file = broca_owner_only::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(undo.join(PLACING_FILE))?;
    for name in names {
        writeln!(file, "{name}")?;
    }
    file.sync_all()?;
    sync_dir(undo)?;
    Ok(())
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
fn check_restored(module: &Module<'_>, scratch: &Path, live: &Path) -> Result<Restored, Refusal> {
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
    let conn = open_read_only(scratch)
        .map_err(|e| Refusal::ScratchUnreadable(format!("open {}: {e}", scratch.display())))?;
    let unreadable = |e: rusqlite::Error| Refusal::ScratchUnreadable(e.to_string());
    // Damage bad enough to stop the check itself is reported as its result.
    match integrity_problems(&conn) {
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
    if !module
        .identifying_namespaces
        .iter()
        .any(|ns| versions.iter().any(|(recorded, _)| recorded == ns))
    {
        return Err(Refusal::ForeignStore(format!(
            "the file has none of this module's migration namespaces ({}); it records {}",
            module.identifying_namespaces.join(", "),
            versions
                .iter()
                .map(|(ns, _)| ns.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        )));
    }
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
    for (namespace, recorded) in &versions {
        if let Some((_, chain)) = module.chains.iter().find(|(known, _)| known == namespace) {
            if recorded > chain {
                return Err(Refusal::NamespaceAhead {
                    namespace: namespace.clone(),
                    recorded: *recorded,
                    chain: *chain,
                });
            }
        }
    }
    Ok(Restored {
        owner,
        store_id: read_store_id(&conn).map_err(unreadable)?,
    })
}

/// The checks against the live directory, under the lease. Returns why the live store
/// could not be read, when it could not; that is not a refusal.
///
/// The store id is compared with `store.high-water`'s, read without changing it: that
/// is the value the module's next open compares the placed copy with. Only when there
/// is no usable sidecar is it compared with the live store's own marker. A copy too
/// old to carry a store id is not compared.
///
/// A live store that cannot be read does not stop the install. A damaged store is
/// what a restore is for, and its files are kept in the undo folder like any other.
fn check_live(
    module: &Module<'_>,
    descriptor: &StorageDescriptor,
    restored: &Restored,
    dir: &Path,
) -> Result<Option<String>, Refusal> {
    let live_path = dir.join(STORE_FILE);
    let mut unreadable = None;
    let live = if live_path.symlink_metadata().is_ok() {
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
    let expected = match crate::sidecar::read(&dir.join(SIDECAR_FILE), module.high_water_module_id)
    {
        crate::sidecar::Found::Usable(body) => Some((body.store_uuid, SIDECAR_FILE.to_string())),
        _ => live
            .and_then(|(_, id)| id)
            .map(|id| (id, "the live store".to_string())),
    };
    if let (Some(restored), Some((expected, source))) = (&restored.store_id, expected) {
        if *restored != expected {
            return Err(Refusal::StoreIdMismatch {
                restored: restored.clone(),
                live: expected,
                source,
                dir: dir.to_path_buf(),
            });
        }
    }
    Ok(unreadable)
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
        write_placing(&undo, &[STORE_FILE]).unwrap();
        broca_owner_only::validate_inheritable_directory(root.path().join(UNDO_DIR)).unwrap();
        broca_owner_only::validate_inheritable_directory(&undo).unwrap();
        broca_owner_only::validate(undo.join(PLACING_FILE)).unwrap();
    }
}
