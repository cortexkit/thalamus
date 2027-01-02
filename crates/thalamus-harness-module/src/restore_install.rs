//! `ck-thalamus-harness restore-install` and `restore`: the harness module's description of
//! its store for the shared placement commands in [`thalamus_high_water::restore_install`],
//! and what the first start after a restore from the backup still has to do.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::{collections::BTreeSet, ffi::OsString};

use cortexkit_store::SqliteStore;
use serde::{Deserialize, Serialize};
use thalamus_harness::ledger;
use thalamus_high_water::restore_install::{self, command, Companion, Module, VerifyError};

use crate::MODULE_ID;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Source {
    Backup,
    RollbackSnapshot,
    Unspecified,
}

#[derive(Serialize, Deserialize)]
struct BackupRestore {
    placement: uuid::Uuid,
    file: restore_install::FileId,
    sessions: Vec<(String, String)>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    kept: BTreeSet<String>,
}

pub(crate) mod fetched;
mod holders;

/// The binary name printed on every line.
pub const BINARY: &str = "ck-thalamus-harness";

/// Migrate the copy without touching the sidecar that describes the live store.
fn migrate(store: Arc<SqliteStore>) -> Result<(), VerifyError> {
    crate::store_schema::migrate(&store)?;
    crate::runner::retention::resume_content_erasure(&store)
        .map_err(|error| VerifyError::Other(error.to_string()))
}

fn check_versions(versions: &[(String, u32)]) -> Result<(), restore_install::Refusal> {
    crate::store_schema::check_floor(|name| {
        versions
            .iter()
            .find(|(recorded, _)| recorded == name)
            .map(|(_, version)| u64::from(*version))
    })
    .map_err(restore_install::Refusal::StoreBeforeSquashPoint)
}
/// Each namespace `--migration-chains` reports, with its highest version.
fn chain_versions() -> Vec<(String, u32)> {
    crate::cli::chain_versions()
        .into_iter()
        .map(|(namespace, version)| (namespace.to_string(), version))
        .collect()
}

/// The harness module's store as the placement command sees it.
pub(crate) fn module(default_dir: PathBuf) -> Module<'static> {
    Module {
        binary: BINARY,
        module_id: MODULE_ID,
        high_water_module_id: MODULE_ID,
        // The daemon's descriptor names `default`; used only for a copy too old to
        // record its owner.
        default_namespace: "default",
        default_dir,
        identifying_namespaces: &[
            crate::store_schema::LEGACY_LEDGER,
            ledger::HARNESS_LEDGER_NAMESPACE,
        ],
        chains: chain_versions(),
        check_versions: Some(check_versions),
        migrate: &migrate,
        check_placement: Some(|dir| {
            holders::check(dir)
                .map_err(|refusal| restore_install::Refusal::HostsMayBeAlive(refusal.to_string()))
        }),
        // Every removal this module journals (expired or deleted runner sessions and
        // pruned head-backup streams) is replayed from the live journal onto the copy
        // before it is placed, so a backup taken before a removal does not bring the
        // content back.
        removals: Some(&crate::removals::REMOVALS),
        chats: Some(count_chats),
        carry: Some(carry_chats),
        undo_files: Some(fetched::undo_files),
        payer: Some(Companion {
            namespace: "thalamus-harness-payer",
            identifying_namespaces: &[crate::payer::store::NAMESPACE],
            chains: crate::payer::store::chain_versions()
                .map(|(namespace, version)| (namespace.to_owned(), version))
                .collect(),
        }),
        closed_history_local: CLOSED_HISTORY_LOCAL,
        ask_run: Some(&ask_run),
        confirm: None,
    }
}

/// How long the service may take to answer about a restore run, over all tries.
const RUN_ANSWER: std::time::Duration = std::time::Duration::from_secs(30);

/// Ask the service about a restore run, over a connection of this program's own: the module
/// is stopped meanwhile.
fn ask_run(run: &str) -> Result<serde_json::Value, String> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| error.to_string())?;
    runtime.block_on(async {
        let service = subc_client_rs::SubcConsumer::connect_default_local(Default::default())
            .await
            .map_err(|error| error.to_string())?;
        service
            .restore_run(run, RUN_ANSWER)
            .await
            .map_err(|error| error.to_string())
    })
}

fn carry_chats(
    files: &restore_install::CarryFiles<'_>,
    bytes: &mut Option<Vec<u8>>,
) -> Result<u64, restore_install::Refusal> {
    let failed =
        |error: serde_json::Error| restore_install::Refusal::VerifyFailed(error.to_string());
    let (kept, size) = thalamus_harness_runner::move_sessions::carry::chats(files)?;
    if let Some(raw) = bytes.as_mut() {
        let mut marker: BackupRestore = serde_json::from_slice(raw).map_err(failed)?;
        marker.kept.extend(kept);
        marker
            .sessions
            .retain(|(reference, _)| !marker.kept.contains(reference));
        *raw = serde_json::to_vec(&marker).map_err(failed)?;
    }
    Ok(size)
}

/// The folder in which each computer says who writes the closed messages on it now.
const CLOSED_HISTORY_LOCAL: &[&str] = &["leases"];

/// This module's entries in the backup catalog (`engram_catalog`).
const ENTRIES: command::Entries<'static> = command::Entries {
    store: "thalamus-harness/store",
    removals: "thalamus-harness/removals",
    closed_history: "thalamus-harness/closed-history",
    payer: "thalamus-harness/payer",
    formats: readable_format,
};

/// The numbers this program declares under `stores` and `formats` in its release
/// manifest: the highest format numbers it can read.
fn readable_format(name: &str) -> Option<u64> {
    if name == "store.db" {
        return Some(u64::from(crate::cli::store_number()));
    }
    if name == "payer/payer.db" {
        return Some(u64::from(crate::payer::store::schema_number()));
    }
    if name == "personal/personal.db" {
        return Some(crate::personal::STORE_NUMBER);
    }
    if name == thalamus_harness_archive::SESSIONS_FORMAT_NAME {
        return Some(thalamus_harness_archive::SESSIONS_FORMAT);
    }
    None
}

/// The sessions of a store that haven't expired. A session whose starter asked for no backup
/// is in a backup's copy all the same, but the next start removes it.
fn count_chats(conn: &rusqlite::Connection, from_backup: bool) -> rusqlite::Result<u64> {
    if !has_sessions(conn)? {
        return Ok(0);
    }
    let count: i64 = conn.query_row(
        &format!(
            "SELECT count(*) FROM harness_runner_session
             WHERE json_extract(record, '$.expired_at') IS NULL AND NOT (?1 AND {NOT_BACKED_UP})"
        ),
        [from_backup],
        |row| row.get(0),
    )?;
    Ok(count.unsigned_abs())
}

fn has_sessions(conn: &rusqlite::Connection) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='harness_runner_session' AND type='table')",
        [],
        |row| row.get(0),
    )
}

/// The condition for a session whose starter's policy says `backup: false`.
const NOT_BACKED_UP: &str = "(json_extract(record, '$.retention_policy.source') IS 'starter'
     AND json_type(record, '$.retention_policy.policy.backup') IS 'false')";

/// Run `ck-thalamus-harness restore <args>` and return the exit code.
pub fn run_restore(args: impl IntoIterator<Item = OsString>) -> i32 {
    let args: Vec<OsString> = args.into_iter().collect();
    let usage = crate::cli::command_usage(command::RESTORE).unwrap_or_default();
    if crate::cli::contains_help(&args) {
        cortexkit_cli_output::outln!("{usage}");
        return 0;
    }
    let module = module(PathBuf::from(cortexkit_store_types::module_data_dir(
        MODULE_ID,
    )));
    command::run(&module, &ENTRIES, &usage, args, |incoming| {
        backup_marker(incoming, Source::Backup)
    })
}

/// Run `ck-thalamus-harness restore-install <args>` and return the exit code.
pub fn run(args: impl IntoIterator<Item = OsString>) -> i32 {
    use cortexkit_cli_output::{errln, outln};

    let args: Vec<OsString> = args.into_iter().collect();
    if crate::cli::contains_help(&args) {
        if let Some(usage) =
            crate::cli::command_usage(thalamus_high_water::restore_install::SUBCOMMAND)
        {
            outln!("{usage}");
            return 0;
        }
    }
    let default_dir = PathBuf::from(cortexkit_store_types::module_data_dir(MODULE_ID));
    let module = module(default_dir);
    let mut source = Source::Unspecified;
    let mut shared = Vec::new();
    for arg in args {
        let mode = if arg == "--from-backup" {
            Source::Backup
        } else if arg == "--rollback-snapshot" {
            Source::RollbackSnapshot
        } else {
            shared.push(arg);
            continue;
        };
        if source != Source::Unspecified {
            errln!("{BINARY} restore-install: use exactly one of --from-backup and --rollback-snapshot\n{}", crate::cli::try_help(thalamus_high_water::restore_install::SUBCOMMAND));
            return 2;
        }
        source = mode;
    }
    if matches!(
        restore_install::parse(shared.iter().cloned(), &module.default_dir),
        Ok(restore_install::Parsed::Help)
    ) {
        outln!("{BINARY} restore-install: use --from-backup for an Engram restore or --rollback-snapshot for a local rollback");
    }
    if let Ok(restore_install::Parsed::Install(request)) =
        restore_install::parse(shared.iter().cloned(), &module.default_dir)
    {
        if let Err(refusal) = holders::check(&request.into) {
            errln!("{BINARY} restore-install: refused: hosts-may-be-alive: {refusal}");
            return 1;
        }
    }
    let restored = match restore_install::parse(shared.iter().cloned(), &module.default_dir) {
        Ok(restore_install::Parsed::Install(request)) => Some(request.scratch),
        _ => None,
    };
    restore_install::command_with_marker(&module, shared, |incoming| {
        if let (Source::Backup, Some(restored)) = (source, &restored) {
            stage_closed_history(restored, incoming)?;
        }
        backup_marker(incoming, source)
    })
}

/// Engram restores each entry of the backup catalog into a folder of its own, named after
/// the entry: the store's copy is somewhere below the first, the files of closed messages
/// are the second's content.
const RESTORED_STORE: &str = "thalamus-harness_store";
const RESTORED_CLOSED_HISTORY: &str = "thalamus-harness_closed-history";

/// The restored files of closed messages that belong to the restored store `restored`.
/// `None` for a backup from before they were in it, and for a copy that was taken out of
/// the folder Engram restored it to.
fn restored_closed_history(restored: &Path) -> Option<PathBuf> {
    let restored = std::path::absolute(restored).ok()?;
    let entry = restored.ancestors().skip(1).find(|folder| {
        folder
            .file_name()
            .is_some_and(|name| name == RESTORED_STORE)
    })?;
    Some(entry.with_file_name(RESTORED_CLOSED_HISTORY)).filter(|folder| folder.is_dir())
}

/// Stage the restored files of closed messages, so that they are placed together with the
/// store whose rows name them.
fn stage_closed_history(restored: &Path, incoming: &Path) -> Result<(), restore_install::Refusal> {
    match restored_closed_history(restored) {
        Some(from) => restore_install::stage_tree(incoming, &from, CLOSED_HISTORY_LOCAL),
        None => {
            cortexkit_cli_output::outln!(
                "{BINARY} restore-install: no {RESTORED_CLOSED_HISTORY} folder beside {RESTORED_STORE}, so the {} folder in the data directory stays as it is",
                restore_install::CLOSED_HISTORY
            );
            Ok(())
        }
    }
}

fn backup_marker(
    incoming: &Path,
    source: Source,
) -> Result<Option<Vec<u8>>, restore_install::Refusal> {
    fetched::clear_copied_provenance(incoming)?;
    let verify_failed =
        |error: crate::Error| restore_install::Refusal::VerifyFailed(error.to_string());
    if source == Source::RollbackSnapshot {
        return Ok(None);
    }
    let sessions = backup_exclusions(incoming).map_err(verify_failed)?;
    if source == Source::Unspecified {
        return if sessions.is_empty() {
            Ok(None)
        } else {
            Err(restore_install::Refusal::VerifyFailed("the copy has backup:false sessions; pass --from-backup for an Engram restore or --rollback-snapshot for a local rollback".into()))
        };
    }
    let marker = BackupRestore {
        placement: uuid::Uuid::new_v4(),
        file: restore_install::FileId::of(incoming)?,
        sessions,
        kept: BTreeSet::new(),
    };
    Ok(Some(
        serde_json::to_vec(&marker).map_err(|error| verify_failed(error.into()))?,
    ))
}

fn backup_exclusions(incoming: &Path) -> Result<Vec<(String, String)>, crate::Error> {
    let conn = rusqlite::Connection::open_with_flags(
        incoming,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )?;
    if !has_sessions(&conn)? {
        return Ok(Vec::new());
    }
    let mut query = conn.prepare(&format!(
        "SELECT session_ref, json_extract(record, '$.lineage') FROM harness_runner_session
         WHERE {NOT_BACKED_UP}
         AND json_extract(record, '$.expired_at') IS NULL ORDER BY session_ref"
    ))?;
    let sessions = query
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?;
    Ok(sessions)
}

/// Finish an explicit restore from the backup before anything is served or recovered: remove
/// the sessions that were never to be backed up, and end what the store still had open, so
/// that nothing runs a second time. Every step can be repeated, and the marker goes last, so
/// a stop in between does them again.
///
/// Only the marker of an explicit placement authorizes this. That `store.high-water` shows
/// an older store isn't enough: a power loss and a rollback look the same there.
#[cfg(test)]
pub(crate) fn finish_backup_restore(
    store: &SqliteStore,
    store_path: &Path,
    report: impl Fn(Option<String>),
) -> Result<(), crate::Error> {
    finish_backup_restore_with(store, store_path, report, |_| Ok(()))
}

pub(crate) fn finish_backup_restore_with<T>(
    store: &SqliteStore,
    store_path: &Path,
    report: impl Fn(Option<String>),
    open: impl FnOnce(&BTreeSet<String>) -> Result<T, crate::Error>,
) -> Result<T, crate::Error> {
    let parent = store_path.parent().ok_or("store path has no parent")?;
    let path = parent.join(restore_install::RESTORE_FROM_BACKUP);
    let raw = match std::fs::read(&path) {
        Ok(raw) => raw,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            report(None);
            return open(&BTreeSet::new());
        }
        Err(error) => return Err(error.into()),
    };
    let marker: BackupRestore = serde_json::from_slice(&raw)?;
    let placed = restore_install::FileId::of(store_path)?;
    // A Unix device number can change when the computer starts again, which may happen before
    // the module's first start. The file is still the placed one then.
    let same = marker.file.ino == placed.ino && (cfg!(unix) || marker.file.dev == placed.dev);
    if !same {
        let mismatch = format!(
            "backup restore marker {} names a different store file; it was not applied",
            marker.placement
        );
        tracing::warn!(target: "lifecycle", %mismatch);
        report(Some(mismatch));
        return open(&BTreeSet::new());
    }
    report(Some(format!(
        "backup restore {} is ending what was open in the backup before serving",
        marker.placement
    )));
    for (reference, lineage) in marker.sessions {
        crate::runner::retention::remove_restored_session(
            store,
            &reference,
            &lineage,
            crate::now().0,
        )?;
    }
    // The same whether the backup was made on this computer or on another one: it is older
    // than what its computer did since.
    let now = crate::now().0;
    crate::runner::from_backup::end_open_work_except(store, now, &marker.kept)?;
    crate::runner::from_backup::end_open_moves_except(
        store,
        &crate::private_fs::resolve_root(parent)?,
        now,
        &marker.kept,
    )?;
    crate::runner::from_backup::record_restored_sessions_except(store, &marker.kept)?;
    // While one of them can't be deleted, the marker stays, and so does the start.
    crate::claude_code::gateway::forget_saved_warming(parent, &marker.kept)?;
    let opened = open(&marker.kept)?;
    std::fs::remove_file(&path)?;
    restore_install::sync_dir(parent)?;
    report(None);
    Ok(opened)
}

#[cfg(test)]
#[path = "restore_install/holders_tests.rs"]
mod holder_tests;

#[cfg(test)]
#[path = "restore_install_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "restore_install/round_tests.rs"]
mod round_tests;

#[cfg(test)]
#[path = "restore_install/fetched_tests.rs"]
mod fetched_tests;

#[cfg(all(test, target_os = "linux"))]
#[path = "restore_install/trial_tests.rs"]
mod trial_tests;
