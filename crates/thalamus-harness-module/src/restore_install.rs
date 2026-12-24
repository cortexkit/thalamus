//! `ck-thalamus-harness restore-install`: the harness module's description of its
//! store for the shared placement command in [`thalamus_high_water::restore_install`].

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use cortexkit_store::SqliteStore;
use serde::{Deserialize, Serialize};
use thalamus_harness::ledger;
use thalamus_high_water::restore_install::{self, Module, VerifyError};

use crate::MODULE_ID;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Source {
    Backup,
    RollbackSnapshot,
    Unspecified,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct BackupRestore {
    placement: uuid::Uuid,
    file: restore_install::FileId,
    sessions: Vec<(String, String)>,
}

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
    }
}

/// Run `ck-thalamus-harness restore-install <args>` and return the exit code.
pub fn run(args: impl IntoIterator<Item = OsString>) -> i32 {
    let args: Vec<OsString> = args.into_iter().collect();
    if crate::cli::contains_help(&args) {
        if let Some(usage) =
            crate::cli::command_usage(thalamus_high_water::restore_install::SUBCOMMAND)
        {
            println!("{usage}");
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
            eprintln!("{BINARY} restore-install: use exactly one of --from-backup and --rollback-snapshot\n{}", crate::cli::try_help(thalamus_high_water::restore_install::SUBCOMMAND));
            return 2;
        }
        source = mode;
    }
    if matches!(
        restore_install::parse(shared.iter().cloned(), &module.default_dir),
        Ok(restore_install::Parsed::Help)
    ) {
        println!("{BINARY} restore-install: use --from-backup for an Engram restore or --rollback-snapshot for a local rollback");
    }
    if let Ok(restore_install::Parsed::Install(request)) =
        restore_install::parse(shared.iter().cloned(), &module.default_dir)
    {
        if let Err(refusal) = holders::check(&request.into) {
            eprintln!("{BINARY} restore-install: refused: hosts-may-be-alive: {refusal}");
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
        Some(from) => restore_install::stage_tree(incoming, &from, &["leases"]),
        None => {
            println!(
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
    if !conn.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='harness_runner_session' AND type='table')", [], |row| row.get::<_, bool>(0))? {
        return Ok(Vec::new());
    }
    let mut query = conn.prepare(
        "SELECT session_ref, json_extract(record, '$.lineage') FROM harness_runner_session
         WHERE json_extract(record, '$.retention_policy.source') = 'starter'
         AND json_type(record, '$.retention_policy.policy.backup') = 'false'
         AND json_extract(record, '$.expired_at') IS NULL ORDER BY session_ref",
    )?;
    let sessions = query
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?;
    Ok(sessions)
}

/// Check only a marker from explicit placement. A high-water restore finding by
/// itself never authorizes any of these removals.
pub(crate) fn finish_backup_restore(
    store: &SqliteStore,
    store_path: &Path,
    report: impl Fn(Option<String>),
) -> Result<(), crate::Error> {
    let parent = store_path.parent().ok_or("store path has no parent")?;
    let path = parent.join(restore_install::RESTORE_FROM_BACKUP);
    let raw = match std::fs::read(&path) {
        Ok(raw) => raw,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            report(None);
            return Ok(());
        }
        Err(error) => return Err(error.into()),
    };
    let marker: BackupRestore = serde_json::from_slice(&raw)?;
    if marker.file != restore_install::FileId::of(store_path)? {
        let mismatch = format!(
            "backup restore marker {} names a different store file; it was not applied",
            marker.placement
        );
        tracing::warn!(target: "lifecycle", %mismatch);
        report(Some(mismatch));
        return Ok(());
    }
    report(Some(format!(
        "backup restore {} is removing sessions before serving",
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
    std::fs::remove_file(&path)?;
    restore_install::sync_dir(parent)?;
    report(None);
    Ok(())
}

#[cfg(test)]
#[path = "restore_install/holders_tests.rs"]
mod holder_tests;

#[cfg(test)]
#[path = "restore_install_tests.rs"]
mod tests;
