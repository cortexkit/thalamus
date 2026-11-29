//! `ck-thalamus-harness restore-install`: the harness module's description of its
//! store for the shared placement command in [`thalamus_high_water::restore_install`].

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use cortexkit_store::{Migration, SqliteStore};
use serde::{Deserialize, Serialize};
use thalamus_harness::ledger;
use thalamus_high_water::restore_install::{self, apply, Module, VerifyError};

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

/// The chains the copy is migrated with: every chain whose migrations are named
/// constants. The chains written inline where their stores open (head backup, OpenCode
/// rows and agent data, runner retention and cleanup), some only when configured, are
/// applied by the module's next start; a copy recording one of them above this binary
/// is still refused, by the version check against `--migration-chains`.
pub(crate) fn chains() -> Vec<(&'static str, &'static [Migration])> {
    vec![
        (
            crate::runner::store::output_refs::NAMESPACE,
            crate::runner::store::output_refs::MIGRATIONS,
        ),
        (
            crate::runner::store::call_identity::NAMESPACE,
            crate::runner::store::call_identity::MIGRATIONS,
        ),
        (
            crate::runner::store::display_rules::NAMESPACE,
            crate::runner::store::display_rules::MIGRATIONS,
        ),
        (
            crate::runner::store::media_backfill::NAMESPACE,
            crate::runner::store::media_backfill::MIGRATIONS,
        ),
        (
            crate::runner::store::session_parts::NAMESPACE,
            crate::runner::store::session_parts::MIGRATIONS,
        ),
        (
            crate::runner::store::tool_call_records::NAMESPACE,
            crate::runner::store::tool_call_records::MIGRATIONS,
        ),
        (
            crate::runner::store::tool_call_records::ROUTE_NAMESPACE,
            crate::runner::store::tool_call_records::ROUTE_MIGRATIONS,
        ),
        (
            crate::runner::store::forks::NAMESPACE,
            crate::runner::store::forks::MIGRATIONS,
        ),
        (
            crate::runner::store::HISTORY_REWRITE_NAMESPACE,
            crate::runner::store::HISTORY_REWRITE_MIGRATIONS,
        ),
        (ledger::HARNESS_LEDGER_NAMESPACE, ledger::MIGRATIONS),
        // Index the ledger's delivery table, so they follow the ledger.
        (
            ledger::DELIVERY_MESSAGE_NAMESPACE,
            ledger::DELIVERY_MESSAGE_MIGRATIONS,
        ),
        (
            ledger::DELIVERY_HANDED_NAMESPACE,
            ledger::DELIVERY_HANDED_MIGRATIONS,
        ),
        (
            ledger::DELIVERY_LANDED_TEXT_NAMESPACE,
            ledger::DELIVERY_LANDED_TEXT_MIGRATIONS,
        ),
        (
            ledger::LATE_RESULTS_NAMESPACE,
            ledger::LATE_RESULTS_MIGRATIONS,
        ),
        (
            crate::bridge::shim::NAMESPACE,
            crate::bridge::shim::MIGRATIONS,
        ),
        (
            ledger::llm_runner::NAMESPACE,
            ledger::llm_runner::MIGRATIONS,
        ),
        (
            thalamus_high_water::NAMESPACE,
            thalamus_high_water::MIGRATIONS,
        ),
        (
            crate::neutral::store::NAMESPACE,
            crate::neutral::store::MIGRATIONS,
        ),
        (
            crate::neutral::store::FLOOR_NAMESPACE,
            crate::neutral::store::FLOOR_MIGRATIONS,
        ),
        (
            crate::neutral::store::NUMBERS_NAMESPACE,
            crate::neutral::store::NUMBERS_MIGRATIONS,
        ),
        (
            crate::neutral::store::OMISSIONS_NAMESPACE,
            crate::neutral::store::OMISSIONS_MIGRATIONS,
        ),
        (
            crate::neutral::store::REPLY_VIEW_NAMESPACE,
            crate::neutral::store::REPLY_VIEW_MIGRATIONS,
        ),
        (
            crate::session_events::store::NAMESPACE,
            crate::session_events::store::MIGRATIONS,
        ),
    ]
}

/// Migrate the copy. The high-water check is not run: it writes the sidecar, which
/// describes the live store and must stay as it is until the module's next start
/// compares the restored copy with it.
fn migrate(store: Arc<SqliteStore>) -> Result<(), VerifyError> {
    for (namespace, migrations) in chains() {
        apply(&store, namespace, migrations)?;
    }
    Ok(())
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
        // `Ledger::open` applies the ledger chain on every start.
        identifying_namespaces: &[ledger::HARNESS_LEDGER_NAMESPACE],
        chains: chain_versions(),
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
            eprintln!("{BINARY} restore-install: use exactly one of --from-backup and --rollback-snapshot");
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
    // Keep help and usage handling in the shared command, but check held hosts before
    // it can take a lease or change the live directory: they can outlive the module.
    if let Ok(restore_install::Parsed::Install(request)) =
        restore_install::parse(shared.iter().cloned(), &module.default_dir)
    {
        if let Err(refusal) = holders::check(&request.into) {
            eprintln!("{BINARY} restore-install: refused: hosts-may-be-alive: {refusal}");
            return 1;
        }
    }
    restore_install::command_with_marker(&module, shared, |incoming| {
        backup_marker(incoming, source)
    })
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
