//! Migration chains for the module's main store and their adoption floor.

mod squash_point;

use cortexkit_store::{Migration, SqliteStore};
use thalamus_high_water::restore_install::{apply, VerifyError};

const MODULE_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("store_schema.sql"),
}];
const ROUTING_ADMISSION_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("routing/admissions.sql"),
}];
const ROUTING_PAID_CREDITS_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: "ALTER TABLE harness_runner_routing_admissions ADD COLUMN paid_credits INTEGER CHECK (paid_credits = 1);",
}];
const STREAM_DISCARD_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("agent_streams/discard.sql"),
}];
const LEGACY_DISCARD_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("agent_streams/discard/legacy.sql"),
}];
const FRAGMENT_DELETE_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("agent_streams/discard/fragments.sql"),
}];
const RETIREMENT_ERASE_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("runner/store/retirement_erase.sql"),
}];
const MEDIA_BOUNDARY_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("runner/store/media_boundary.sql"),
}];
const TOOL_CALL_PRUNE_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("runner/store/tool_call_prune.sql"),
}];
const DELIVERY_SESSION_INDEX_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("runner/store/delivery_session_index.sql"),
}];
const BUDGET_RELEASE_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("runner/store/budget_release.sql"),
}];
const HELD_STEP_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("runner/store/held_steps.sql"),
}];
const PAYER_PENDING_RUN_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("runner/store/payer_pending_run.sql"),
}];
const BLOCK_ORDER_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("runner/store/block_order.sql"),
}];
const STOPPED_STEPS_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("runner/store/stopped_steps.sql"),
}];
const SUBMIT_CALL_INDEX_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("runner/store/submit_call_index.sql"),
}];
const CALL_RECOVERY_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("runner/store/call_recovery.sql"),
}];
const IDLE_CHECK_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: concat!(
        "CREATE INDEX IF NOT EXISTS harness_runner_unsettled_run ON harness_runner_run(session_ref) WHERE ",
        include_str!("runner/store/idle_run.sql"),
        "; CREATE INDEX IF NOT EXISTS harness_runner_unsettled_send ON harness_runner_send(session_ref) WHERE ",
        include_str!("runner/store/idle_send.sql"),
        ";"
    ),
}];
const TOOL_RESULT_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("runner/store/tool_result.sql"),
}];
const CLOSED_PART_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("runner/store/closed_parts.sql"),
}];
const CLIENT_MESSAGE_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("runner/store/client_messages.sql"),
}];
const PRE_TOOL_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("runner/store/pre_tool.sql"),
}];
const POST_TOOL_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("runner/store/post_tool.sql"),
}];
const STEP_PICTURE_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("runner/store/step_pictures.sql"),
}];
const JOURNAL_POSITION_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("agent_streams/journal_position.sql"),
}];
const BRING_BACK_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("agent_streams/bring_back.sql"),
}];
const CHOSEN_FOLDER_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("agent_streams/chosen_folder.sql"),
}];
const BRING_BACK_HELD_FILES_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("agent_streams/bring_back_held_files.sql"),
}];
const OPEN_TURN_NOTE_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("runner/store/open_turn_notes.sql"),
}];
const RIDE_REF_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("runner/store/ride_refs.sql"),
}];
const RESTORED_SESSION_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("runner/store/restored_sessions.sql"),
}];
const BUDGET_RELEASE_RUN_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("runner/store/budget_release_run.sql"),
}];
const BUDGET_RELEASE_UNUSED_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("runner/store/budget_release_unused.sql"),
}];
const BUDGET_RELEASE_OWNER_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("runner/store/budget_release_owner.sql"),
}];
const CARD_WITHDRAWAL_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("runner/store/card_withdrawal.sql"),
}];
const LATE_DISPATCH_EPOCH_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("runner/store/late_dispatch_epoch.sql"),
}];
/// Agent moves: cut, reply and freeze state, the receiver's staging journal and pending
/// runner records, and the session-ref stream cursors.
/// They first ship in the same build, so they share one chain.
const AGENT_DATA_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: concat!(
        include_str!("agent_data/schema.sql"),
        "\n",
        include_str!("runner_snapshot/pending.sql"),
        "\n",
        include_str!("agent_streams/session_ref.sql"),
        "\n",
        include_str!("agent_data/receive/schema.sql")
    ),
}];

pub const LEGACY_LEDGER: &str = "harness_ledger";

const OWN_SIGNS_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("runner/store/own_signs.sql"),
}];

const LATE_CALL_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("runner/store/late_calls.sql"),
}];

const FETCHED_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("runner/store/fetched.sql"),
}];

const HEAD_BACKUP_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("agent_streams/backup.sql"),
}];

pub const CHAINS: [(&str, &[Migration]); 47] = [
    (
        thalamus_high_water::NAMESPACE,
        thalamus_high_water::MIGRATIONS,
    ),
    (
        thalamus_harness::ledger::HARNESS_LEDGER_NAMESPACE,
        thalamus_harness::ledger::MIGRATIONS,
    ),
    ("thalamus", MODULE_MIGRATIONS),
    ("thalamus_routing_admissions", ROUTING_ADMISSION_MIGRATIONS),
    ("thalamus_agent_data", AGENT_DATA_MIGRATIONS),
    ("thalamus_stream_discard", STREAM_DISCARD_MIGRATIONS),
    ("thalamus_media_boundary", MEDIA_BOUNDARY_MIGRATIONS),
    ("thalamus_legacy_discard", LEGACY_DISCARD_MIGRATIONS),
    ("thalamus_fragment_delete", FRAGMENT_DELETE_MIGRATIONS),
    ("thalamus_tool_call_prune", TOOL_CALL_PRUNE_MIGRATIONS),
    ("thalamus_retirement_erase", RETIREMENT_ERASE_MIGRATIONS),
    (
        "thalamus_delivery_session_index",
        DELIVERY_SESSION_INDEX_MIGRATIONS,
    ),
    ("thalamus_import", crate::runner::import::MIGRATIONS),
    ("thalamus_budget_release", BUDGET_RELEASE_MIGRATIONS),
    ("thalamus_held_steps", HELD_STEP_MIGRATIONS),
    ("thalamus_payer_pending_run", PAYER_PENDING_RUN_MIGRATIONS),
    ("thalamus_block_order", BLOCK_ORDER_MIGRATIONS),
    ("thalamus_stopped_steps", STOPPED_STEPS_MIGRATIONS),
    ("thalamus_submit_call_index", SUBMIT_CALL_INDEX_MIGRATIONS),
    (
        "thalamus_import_prepare",
        crate::runner::import::PREPARE_MIGRATIONS,
    ),
    ("thalamus_tool_result", TOOL_RESULT_MIGRATIONS),
    ("thalamus_call_recovery", CALL_RECOVERY_MIGRATIONS),
    ("thalamus_late_calls", LATE_CALL_MIGRATIONS),
    ("thalamus_fetched", FETCHED_MIGRATIONS),
    ("thalamus_idle_checks", IDLE_CHECK_MIGRATIONS),
    ("thalamus_closed_parts", CLOSED_PART_MIGRATIONS),
    ("thalamus_client_messages", CLIENT_MESSAGE_MIGRATIONS),
    ("thalamus_pre_tool", PRE_TOOL_MIGRATIONS),
    ("thalamus_post_tool", POST_TOOL_MIGRATIONS),
    ("thalamus_step_pictures", STEP_PICTURE_MIGRATIONS),
    ("thalamus_journal_position", JOURNAL_POSITION_MIGRATIONS),
    ("thalamus_bring_back", BRING_BACK_MIGRATIONS),
    (
        "thalamus_bring_back_chosen_folder",
        CHOSEN_FOLDER_MIGRATIONS,
    ),
    (
        "thalamus_bring_back_held_files",
        BRING_BACK_HELD_FILES_MIGRATIONS,
    ),
    ("thalamus_open_turn_notes", OPEN_TURN_NOTE_MIGRATIONS),
    ("thalamus_ride_refs", RIDE_REF_MIGRATIONS),
    (
        "thalamus_import_deletion",
        crate::runner::import::DELETION_MIGRATIONS,
    ),
    ("thalamus_restored_sessions", RESTORED_SESSION_MIGRATIONS),
    ("thalamus_budget_release_run", BUDGET_RELEASE_RUN_MIGRATIONS),
    (
        "thalamus_routing_paid_credits",
        ROUTING_PAID_CREDITS_MIGRATIONS,
    ),
    (
        "thalamus_limits_word",
        crate::routing::limits_word::MIGRATIONS,
    ),
    (
        "thalamus_budget_release_owner",
        BUDGET_RELEASE_OWNER_MIGRATIONS,
    ),
    (
        "thalamus_late_dispatch_epoch",
        LATE_DISPATCH_EPOCH_MIGRATIONS,
    ),
    ("thalamus_card_withdrawal", CARD_WITHDRAWAL_MIGRATIONS),
    // Before the next one: its rule asks whether that one was applied by an earlier start.
    ("thalamus_own_signs", OWN_SIGNS_MIGRATIONS),
    ("thalamus_head_backup", HEAD_BACKUP_MIGRATIONS),
    (
        "thalamus_budget_release_unused",
        BUDGET_RELEASE_UNUSED_MIGRATIONS,
    ),
];

pub fn migrate(store: &SqliteStore) -> Result<(), VerifyError> {
    for (namespace, migrations) in CHAINS {
        apply(store, namespace, migrations)?;
    }
    Ok(())
}

/// An upgraded store keeps these records, including when `move-sessions` reads it.
pub use squash_point::CHAINS as OLD_CHAINS;

/// Check just the retired chains the squash replaces. New chain versions are checked by
/// the regular compatibility check, and a partial new set can finish after an interruption.
pub fn check_floor(recorded: impl Fn(&str) -> Option<u64>) -> Result<(), String> {
    if OLD_CHAINS.iter().all(|(name, _)| recorded(name).is_none()) {
        return Ok(());
    }
    let problems = OLD_CHAINS
        .iter()
        .filter_map(|&(name, expected)| match recorded(name) {
            Some(version) if version == expected => None,
            Some(version) => Some(format!(
                "{name} is at version {version}, expected {expected}"
            )),
            None => Some(format!("{name} is missing (expected version {expected})")),
        })
        .collect::<Vec<_>>();
    if problems.is_empty() {
        return Ok(());
    }
    Err(format!(
        "run Thalamus build fed625f31 first; {}",
        problems.join("; ")
    ))
}

pub fn migrate_main(store: &SqliteStore) -> Result<(), crate::Error> {
    migrate(store).map_err(|err| match err {
        VerifyError::Ahead {
            namespace,
            recorded,
            chain,
        } => format!(
            "store chain {namespace} is at version {recorded}; this build knows up to {chain}"
        )
        .into(),
        VerifyError::Other(detail) => detail.into(),
    })
}

/// A database in memory with the chains that `takes` names, applied without the library that does
/// it in a real store. The library keeps their versions in a table that one migration reads.
#[cfg(any(test, feature = "test-seams"))]
pub fn in_memory(takes: impl Fn(&str) -> bool) -> rusqlite::Connection {
    let db = rusqlite::Connection::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE cortexkit_schema_version (namespace TEXT, version INTEGER)")
        .unwrap();
    for (_, chain) in CHAINS.into_iter().filter(|(name, _)| takes(name)) {
        for migration in chain {
            db.execute_batch(migration.statements).unwrap();
        }
    }
    db
}
