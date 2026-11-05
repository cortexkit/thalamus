//! Durable state of the module's `llm-runner/v1` surface, in a namespace of its own so a
//! rollback build that predates it never sees a version it cannot open.
//!
//! The tables hold JSON records the module writes and reads; this crate only owns their
//! migration chain. Every row is keyed by the session's `session_ref` (the role's
//! correlation key of the route's bind identity).
use super::*;

pub const NAMESPACE: &str = "harness_runner";
pub const VERSION: u32 = 8;
pub const MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: "CREATE TABLE harness_runner_session (session_ref TEXT PRIMARY KEY NOT NULL, record TEXT NOT NULL, updated_at INTEGER NOT NULL);
CREATE TABLE harness_runner_send (session_ref TEXT NOT NULL, send_id TEXT NOT NULL, seq INTEGER NOT NULL, record TEXT NOT NULL, PRIMARY KEY(session_ref, send_id));
CREATE TABLE harness_runner_run (session_ref TEXT NOT NULL, run_id TEXT NOT NULL, seq INTEGER NOT NULL, record TEXT NOT NULL, PRIMARY KEY(session_ref, run_id));
CREATE TABLE harness_runner_adopt (session_ref TEXT NOT NULL, send_id TEXT NOT NULL, record TEXT NOT NULL, PRIMARY KEY(session_ref, send_id));
CREATE TABLE harness_runner_event (session_ref TEXT NOT NULL, wal_seq INTEGER NOT NULL, sub_index INTEGER NOT NULL, event TEXT NOT NULL, PRIMARY KEY(session_ref, wal_seq, sub_index));
CREATE TABLE harness_runner_tombstone (session_ref TEXT NOT NULL, lineage TEXT NOT NULL, expired_at INTEGER NOT NULL, deleted INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(session_ref, lineage));",
}, Migration {
    version: 2,
    statements: "CREATE TABLE harness_runner_system (session_ref TEXT PRIMARY KEY NOT NULL, lineage TEXT NOT NULL, model TEXT NOT NULL, host TEXT NOT NULL);",
}, Migration {
    version: 3,
    statements: include_str!("llm_runner_entries.sql"),
}, Migration {
    version: 4,
    statements: include_str!("llm_runner_authority.sql"),
}, Migration {
    version: 5,
    statements: include_str!("llm_runner_projections.sql"),
}, Migration {
    version: 6,
    statements: include_str!("llm_runner_compaction.sql"),
}, Migration {
    version: 7,
    statements: include_str!("llm_runner_media.sql"),
}, Migration {
    version: 8,
    statements: include_str!("llm_runner_harness_content.sql"),
}];

/// Install the runner tables on `store`. A store recorded at a newer version of this
/// namespace is refused by name, never opened.
pub fn enable(store: &SqliteStore) -> Result<()> {
    let outcome = store.migrate(NAMESPACE, MIGRATIONS)?;
    if outcome.store_ahead() {
        return Err(LedgerRefusal::SchemaAhead {
            recorded: outcome.recorded,
            supported: outcome.chain_max,
        }
        .into());
    }
    Ok(())
}

pub const WINDOW_NAMESPACE: &str = "runner_window";
pub const WINDOW_VERSION: u32 = 4;

pub const WINDOW_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("llm_runner_window.sql"),
}, Migration {
    version: 2,
    statements: "ALTER TABLE harness_runner_window ADD COLUMN row_count INTEGER NOT NULL DEFAULT 0;
UPDATE harness_runner_window SET row_count=(SELECT COUNT(*) FROM harness_runner_entry e WHERE e.session_ref=harness_runner_window.session_ref AND e.lineage=harness_runner_window.lineage);
CREATE TABLE harness_runner_resync (session_ref TEXT PRIMARY KEY, record TEXT NOT NULL);
CREATE TABLE harness_runner_retired_source (session_ref TEXT NOT NULL, mid TEXT NOT NULL, PRIMARY KEY(session_ref,mid)) WITHOUT ROWID;
CREATE INDEX harness_runner_cut_marker ON harness_runner_window(session_ref,json_extract(cut,'$.mid'));",
}, Migration {
    version: 3,
    statements: "CREATE INDEX harness_runner_send_delivery ON harness_runner_send(session_ref,json_extract(record,'$.delivery_id'));",
}, Migration {
    // Version 1 gained these three indexes after some stores had already applied it,
    // and a store never reruns a version it recorded. Such a store lacked them, and
    // every query naming one failed with "no such index". `IF NOT EXISTS` leaves a
    // store that has them unchanged. Never edit a version that has shipped: add one.
    version: 4,
    statements: "CREATE INDEX IF NOT EXISTS harness_runner_entry_origin_order ON harness_runner_entry(session_ref, lineage, origin, ordinal);
CREATE INDEX IF NOT EXISTS harness_runner_unowned_mid ON harness_runner_entry(session_ref, lineage, mid) WHERE run_id IS NULL;
CREATE INDEX IF NOT EXISTS harness_runner_unowned_parent ON harness_runner_entry(session_ref, lineage, parent_mid) WHERE run_id IS NULL;",
}];

/// Install window storage without converting older sessions. Their marker digests
/// were not recorded, so importing them would invent an unverifiable window anchor.
pub fn enable_window(store: &SqliteStore) -> Result<()> {
    let outcome = store.migrate(WINDOW_NAMESPACE, WINDOW_MIGRATIONS)?;
    if outcome.store_ahead() {
        return Err(LedgerRefusal::SchemaAhead {
            recorded: outcome.recorded,
            supported: outcome.chain_max,
        }
        .into());
    }
    Ok(())
}
