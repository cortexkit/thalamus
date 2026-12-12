//! `ck-thalamus-harness move-sessions`: copy sessions' records from another runner's
//! store into this module's store, offline, so the sessions continue here with the same
//! history, message numbers, compaction state, sends and tool-call records.
//!
//! A session's identity in every store is its `session_ref`, the llm-runner reference
//! over the runner hosting it, its harness and its host session id (contract §14.1). A
//! session moving to this module from another runner gets a new reference, so its rows
//! can't be copied as they are: every row keyed by the old reference is copied under the
//! new one. The session record is reserialized with its `launch.session_ref` updated;
//! an owner the old runner recorded for itself becomes this module. Session event bodies
//! keep their original bytes except for `session_ref`, when present; their keys and
//! digests are updated as needed. Call keys, send ids and delivery ids are kept. For
//! tables with a store-wide sequence, the target assigns new sequence numbers.
//!
//! The calls the session held keep the keys the old runner minted, and are served naming
//! it as their carrier (llm-runner §9.16 `imported_call_carrier`). The session record
//! records the last entry the old runner held ([`ImportedCalls`]); every call in an entry
//! up to it is the old runner's, every later one this module's.
//!
//! Both modules must be stopped: the target is opened under its writer lease, and the
//! source is only read. The copy is one write transaction on the target, which counts
//! the copied counters in the target's restore check (`thalamus-high-water`) as the module
//! does when it writes them. It refuses, changing nothing, when the target already holds
//! a moved session, when a session has a tool call still out (its late result would come
//! to the old runner), or when a table holding rows for a moved session is one it doesn't
//! know how to move.

use crate::runner::call_identity::{ImportedCalls, Through};
use crate::sqlite_integer::{read_optional_u64, read_u64, read_usize};
use rusqlite::{types::Value as Sql, Connection, OpenFlags, OptionalExtension};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::OsString,
    path::{Path, PathBuf},
    sync::Arc,
};

pub const SUBCOMMAND: &str = "move-sessions";

const USAGE: &str = "move-sessions --from <store> --to <store> --runner-from <module> --session <id>... [--harness <name>] [--dry-run]";

/// What the command was asked to do.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Args {
    /// The other runner's `store.db`, only read.
    pub from: PathBuf,
    /// This module's `store.db`, written.
    pub to: PathBuf,
    /// The module id of the runner the sessions move from.
    pub runner_from: String,
    /// The sessions' harness; `pi` unless named.
    pub harness: String,
    /// The host session ids of the sessions to move.
    pub sessions: Vec<String>,
    /// Report the planned copy after read-only checks, without running write-time checks.
    pub dry_run: bool,
}

pub(crate) fn parse(args: Vec<OsString>) -> Result<Args, String> {
    let try_here = || crate::cli::try_help(SUBCOMMAND);
    let mut args = args.into_iter();
    let (mut from, mut to, mut runner_from, mut harness) = (None, None, None, None);
    let mut sessions = Vec::new();
    let mut dry_run = false;
    while let Some(arg) = args.next() {
        let mut value = |flag: &str| {
            args.next()
                .filter(|v| !v.is_empty() && !v.to_string_lossy().starts_with("--"))
                .ok_or(format!("{} requires a value\n{}", flag, try_here()))
        };
        let text = |value: OsString, flag: &str| {
            value
                .into_string()
                .map_err(|_| format!("{} must be text\n{}", flag, try_here()))
        };
        match arg.to_str() {
            Some("--from") if from.is_none() => from = Some(PathBuf::from(value("--from")?)),
            Some("--to") if to.is_none() => to = Some(PathBuf::from(value("--to")?)),
            Some("--runner-from") if runner_from.is_none() => {
                runner_from = Some(text(value("--runner-from")?, "--runner-from")?)
            }
            Some("--harness") if harness.is_none() => {
                harness = Some(text(value("--harness")?, "--harness")?)
            }
            Some("--session") => sessions.push(text(value("--session")?, "--session")?),
            Some("--dry-run") if !dry_run => dry_run = true,
            _ => {
                return Err(format!(
                    "unknown argument: {}: {USAGE}\n{}",
                    arg.to_string_lossy(),
                    try_here()
                ))
            }
        }
    }
    let runner_from = runner_from.ok_or(format!(
        "--runner-from <module> is required\n{}",
        try_here()
    ))?;
    if runner_from == crate::MODULE_ID {
        return Err(format!(
            "--runner-from names this module; sessions move into {} from another runner",
            crate::MODULE_ID
        ));
    }
    if sessions.is_empty() {
        return Err(format!(
            "at least one --session <id> is required: {USAGE}\n{}",
            try_here()
        ));
    }
    if sessions.iter().collect::<BTreeSet<_>>().len() != sessions.len() {
        return Err("a session is named twice".into());
    }
    Ok(Args {
        from: from.ok_or(format!("--from <store> is required\n{}", try_here()))?,
        to: to.ok_or(format!("--to <store> is required\n{}", try_here()))?,
        runner_from,
        harness: harness.unwrap_or_else(|| crate::pi_head::HARNESS.into()),
        sessions,
        dry_run,
    })
}

/// Run the subcommand; answers the process exit code.
pub fn run(args: Vec<OsString>) -> i32 {
    if crate::cli::contains_help(&args) {
        if let Some(usage) = crate::cli::command_usage(SUBCOMMAND) {
            println!("{usage}");
            return 0;
        }
    }
    let result = parse(args).and_then(|args| move_sessions(&args).map_err(|e| e.to_string()));
    match result {
        Ok(report) => {
            println!(
                "{}",
                serde_json::to_string_pretty(&report).unwrap_or_default()
            );
            0
        }
        Err(error) => {
            eprintln!("move-sessions: {error}");
            2
        }
    }
}

/// How the command treats one table of a store.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Treatment {
    /// Rows keyed by `session_ref`: copied with the column set to the new reference.
    SessionRef,
    /// `harness_runner_session`: copied like [`Self::SessionRef`], its record's
    /// `launch.session_ref` and old-runner owner rewritten, and its imported calls
    /// recorded.
    SessionRecord,
    /// `harness_event_body`: copied like [`Self::SessionRef`], each body's `session_ref`
    /// rewritten, and its digest and its key, which begin with the reference, made again
    /// from the rewritten body.
    EventBodies,
    /// `runner_retention`: the session's write fence, keyed by its reference in a column
    /// named `session`.
    RetentionFence,
    /// Rows a trigger writes from another moved table's rows: never copied themselves.
    /// If the source has any, the target row count must match after the copy.
    ByTrigger,
    /// The delivery ledger's rows, keyed by the host session id in column `session`,
    /// which the move doesn't change: copied as they are. A table with a sequence column
    /// gets new sequence numbers from the target.
    HostSession { sequence: Option<&'static str> },
    /// Content-addressed parts of session records (`$part` digests): the parts a moved
    /// record names are copied when the target doesn't hold them yet.
    SessionParts,
    /// Source-only state, such as store metadata or grants from the source's router.
    /// Nothing is copied.
    NotMoved(&'static str),
    /// Rows a moved session must not have: the command refuses when it finds any.
    Refused(&'static str),
}

/// How the session's rows are treated when the module id stays the same but the
/// host, ledger and plan all belong to a different computer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SnapshotTreatment {
    Keep,
    Entry,
    Session,
    Display,
    OutputContent,
    Local,
    Derived,
    Busy(&'static str),
}

/// Both move paths classify session-keyed tables here. The offline command can
/// carry machine state between runner installations; a computer move cannot.
pub(crate) const TABLES: &[(&str, Treatment, SnapshotTreatment)] =
    {
        use SnapshotTreatment::*;
        use Treatment::*;
        &[
        ("harness_runner_session", SessionRecord, Session),
        ("runner_move_cut", NotMoved("the source's agent-data cut state"), Local),
        ("runner_move_reply", NotMoved("the source's agent-data replies"), Local),
        ("thalamus_import_receipt", NotMoved("local import replies"), Local),
        ("thalamus_import_claim", NotMoved("local import staging"), Local),
        ("thalamus_import_installed", NotMoved("local import records and files"), Local),
        ("thalamus_import_range", NotMoved("local import numbering ranges"), Local),
        ("runner_move_receive", Refused("a staged computer import"), Local),
        (
            "runner_move_freeze",
            Refused("the session is frozen for an agent-data cut"),
            // A snapshot is taken under its own freeze, which stays on the source.
            Local,
        ),
        ("runner_retention", RetentionFence, Keep),
        ("harness_runner_session_part", SessionParts, Local),
        ("harness_runner_pending_import", Refused("a pending computer import"), Local),
        ("harness_runner_imported_display", SessionRef, Keep),
        ("harness_runner_imported_media", SessionRef, Keep),
        ("harness_runner_send", SessionRef, Display),
        ("harness_send_notice_position", SessionRef, Local),
        ("harness_send_notice_sequence", SessionRef, Local),
        ("harness_runner_run", SessionRef, Display),
        ("harness_runner_adopt", SessionRef, Local),
        ("harness_runner_event", SessionRef, Local),
        // Tool major-change rows in the same cursor order as the event log above.
        ("harness_runner_tool_change", SessionRef, Local),
        ("harness_runner_tool_catalog", SessionRef, Local),
        ("harness_runner_tool_catalog_install", SessionRef, Busy("tool_install_pending")),
        ("harness_runner_tool_catalog_ready", SessionRef, Local),
        ("harness_runner_tool_catalog_probe", SessionRef, Local),
        ("harness_runner_tombstone", SessionRef, Local),
        ("harness_runner_system", SessionRef, Local),
        ("harness_runner_lineage", SessionRef, Keep),
        ("harness_runner_run_summary", SessionRef, Keep),
        ("harness_runner_crash_edit", SessionRef, Keep),
        ("harness_runner_entry", SessionRef, Entry),
        ("harness_runner_entry_part", SessionRef, Keep),
        ("harness_runner_entry_fact", SessionRef, Local),
        ("harness_runner_entry_media", SessionRef, Keep),
        ("harness_runner_transition", SessionRef, Keep),
        ("harness_runner_history_rewrite", SessionRef, Keep),
        ("harness_runner_landing_intent", SessionRef, Busy("send_queued")),
        ("harness_runner_content_source", SessionRef, Local),
        ("harness_runner_window", SessionRef, Keep),
        ("harness_runner_message_index", SessionRef, Keep),
        ("harness_runner_message_numbers", SessionRef, Keep),
        // How far the fill of the rows above got, so the target resumes it.
        ("harness_runner_number_fill", SessionRef, Keep),
        // The stretches whose numbers can't be placed, fixed for the session's life.
        ("harness_runner_number_unknown", SessionRef, Keep),
        ("harness_runner_window_tag", SessionRef, Keep),
        ("harness_runner_window_transport", SessionRef, Keep),
        ("harness_runner_window_view", SessionRef, Keep),
        ("harness_runner_mid_owner", SessionRef, Keep),
        ("harness_runner_call", SessionRef, Display),
        ("harness_runner_native_pending", SessionRef, Busy("call_pending")),
        ("harness_runner_live_call", SessionRef, Busy("call_pending")),
        ("harness_runner_run_steer", SessionRef, Local),
        ("harness_runner_call_cursor", SessionRef, Local),
        ("harness_runner_resync", SessionRef, Busy("resync_pending")),
        ("harness_runner_retired_source", SessionRef, Keep),
        ("harness_runner_cleanup", SessionRef, Busy("cleanup_pending")),
        ("harness_runner_retirement_erase", Refused("session content erasure is pending"), Local),
        ("harness_runner_user_command", SessionRef, Local),
        ("harness_runner_media", SessionRef, Keep),
        // Portable snapshots carry the ordinal in their session member.
        ("harness_runner_media_boundary", SessionRef, Local),
        ("harness_runner_upload", SessionRef, Local),
        ("harness_runner_upload_chunk", SessionRef, Local),
        ("harness_runner_upload_send", SessionRef, Local),
        ("harness_runner_upload_digest", SessionRef, Local),
        ("harness_runner_usage_step", SessionRef, Local),
        ("harness_runner_session_usage", SessionRef, Local),
        ("harness_runner_model_digest", SessionRef, Local),
        ("harness_runner_call_dispatch", SessionRef, Keep),
        ("harness_runner_call_times", SessionRef, Keep),
        ("harness_runner_tool_call", SessionRef, Local),
        ("harness_runner_yielded_call", SessionRef, Local),
        ("harness_runner_signed_floor", SessionRef, Keep),
        // The provider notices the session already took, so a moved session isn't told of
        // a background command's completion a second time.
        ("harness_runner_provider_notice_key", SessionRef, Keep),
        ("harness_runner_offered_tools", SessionRef, Local),
        ("harness_runner_stop_all", SessionRef, Local),
        ("harness_runner_request_answers", SessionRef, Local),
        ("harness_runner_step_refusals", SessionRef, Local),
        ("harness_runner_run_request_facts", SessionRef, Local),
        ("harness_runner_report_acks", SessionRef, Local),
        // The old module owns the routing grants and the order of its observation outbox.
        // A run on the target obtains its own grants.
        (
            "harness_runner_routing_admissions",
            NotMoved("open grants against the source module's routing identity"),
            Local,
        ),
        // The source module releases its own budget holds and keeps the facts of the
        // steps it sent under them. A run on the target places and prices its own.
        (
            "harness_runner_budget_release",
            NotMoved("pending releases of the source module's budget holds"),
            Local,
        ),
        (
            "harness_runner_held_step",
            NotMoved("step facts under the source module's budget holds"),
            Local,
        ),
        // This Stop still names a live process in the source module's containment.
        // Moving its terminal run must not strand the outstanding native interrupt.
        (
            "harness_runner_deferred_interrupts",
            Refused("a pending native Stop must settle before the session can move"),
            Busy("stop_pending"),
        ),
        ("harness_runner_restore_calls", SessionRef, Local),
        ("harness_runner_payer_report", SessionRef, Local),
        ("harness_runner_payer_awaiting", SessionRef, Local),
        ("harness_runner_output_ref_set", SessionRef, Keep),
        // Range reads can resolve these content-addressed snapshots only here, even
        // when their bytes were originally captured from a host's tool result.
        ("harness_runner_output_ref_content", SessionRef, OutputContent),
        ("harness_runner_output_ref_request", SessionRef, Local),
        ("harness_runner_output_ref_catalog", SessionRef, Local),
        ("harness_runner_output_ref_id", ByTrigger, Derived),
        ("harness_runner_resealed_replies", SessionRef, Keep),
        // The session's agent stream: its cursor, and the record ids the stream holds. The
        // moved session goes on writing the same container's stream, which the row names.
        ("harness_runner_agent_stream", SessionRef, Local),
        ("harness_runner_agent_stream_id", SessionRef, Local),
        (
            "harness_runner_move_stream",
            NotMoved("Engram cannot rename the source session-ref container"),
            Local,
        ),
        (
            "harness_runner_move_stream_id",
            NotMoved("the record index belongs to the source session-ref container"),
            Local,
        ),
        // A discard authorizes deletion of streams under this module's binding on
        // this computer. That authorization must not travel with the session.
        (
            "harness_runner_stream_discard",
            NotMoved("stream discard belongs to the source's Engram binding"),
            Local,
        ),
        // Deleting a head's old backup containers is bookkeeping for this computer's
        // Engram binding; a moved session starts with none.
        (
            "harness_runner_legacy_discard",
            NotMoved("old-container deletion belongs to the source's Engram binding"),
            Local,
        ),
        ("runner_compaction_session", SessionRef, Keep),
        ("runner_compaction_progress", SessionRef, Keep),
        ("runner_history_floor", SessionRef, Keep),
        ("runner_part_number", SessionRef, Keep),
        ("runner_part_omission", SessionRef, Keep),
        ("runner_reply_view", SessionRef, Keep),
        // The highest statement stamp the session reserved, so the moved session's stamps
        // keep rising above the ones its provider already holds.
        ("runner_statement_seq", SessionRef, Keep),
        ("harness_event_body", EventBodies, Local),
        ("harness_fact_outbox", NotMoved("the source's event publisher outbox"), Local),
        ("harness_fact_skipped", NotMoved("the source's event publisher gaps"), Local),
        ("harness_fact_metrics", NotMoved("the source's event publisher counters"), Local),
        ("harness_runner_deleted_call", NotMoved("the source's late-result exclusions"), Local),
        ("harness_runner_routing_outbox", NotMoved("the source's routing reports"), Local),
        ("harness_runner_fork_ask", NotMoved("asks belong to the source's forks"), Local),
        ("harness_delivery", HostSession { sequence: None }, Local),
        ("harness_provider_target", HostSession { sequence: None }, Local),
        (
            "harness_emulated_steer",
            HostSession {
                sequence: Some("sequence"),
            },
            Local,
        ),
        ("harness_adapter_checkpoint", HostSession { sequence: None }, Local),
        (
            "cortexkit_schema_version",
            NotMoved("the store's own migration record"),
            Local,
        ),
        (
            "high_water_clock",
            NotMoved("the store's restore-check clocks, raised by the copy"),
            Local,
        ),
        (
            "high_water_marker",
            NotMoved("the store's own restore-check identity"),
            Local,
        ),
        (
            "high_water_floor",
            NotMoved("the store's own restore-check floors"),
            Local,
        ),
        (
            "high_water_scrub",
            NotMoved("the store's own restore history"),
            Local,
        ),
        (
            "harness_runner_display_rules",
            NotMoved("the display rules the store's pages were served under"),
            Local,
        ),
        (
            "harness_runner_retired_native",
            NotMoved("host sessions whose cleanup finished, by native id"),
            Local,
        ),
        (
            "harness_outbox",
            NotMoved("an older build's callback outbox, which nothing reads"),
            Local,
        ),
        (
            "harness_callback_refusal",
            NotMoved("an older build's callback outbox, which nothing reads"),
            Local,
        ),
        (
            "harness_late_result",
            NotMoved("late results of calls the old runner sent, which it is the custodian of"),
            Local,
        ),
        (
            "harness_late_cursor",
            NotMoved("the old runner's own place in each provider's late-result feed"),
            Local,
        ),
        ("harness_agent_swap", NotMoved("the agent-data move switch"), Local),
        (
            "harness_runner_payer_outbox",
            NotMoved("payer rows already decided, written to the payer store by attempt"),
            Local,
        ),
        ("harness_agent_move", NotMoved("agent-data moves, by cut"), Local),
        ("harness_agent_reply", NotMoved("agent-data moves, by cut"), Local),
        (
            "harness_agent_payload",
            NotMoved("agent-data moves, by cut"),
            Local,
        ),
        ("harness_agent_probe", NotMoved("agent-data moves, by cut"), Local),
        (
            "harness_runner_media_backfill",
            Refused("an OpenCode 2 media repair, which only OpenCode 2 sessions have"),
            Busy("media_repair_pending"),
        ),
        (
            "harness_runner_media_backfill_candidate",
            Refused("an OpenCode 2 media repair, which only OpenCode 2 sessions have"),
            Busy("media_repair_pending"),
        ),
        (
            "harness_runner_media_backfill_staged",
            Refused("an OpenCode 2 media repair, which only OpenCode 2 sessions have"),
            Busy("media_repair_pending"),
        ),
        (
            "harness_runner_media_backfill_totals",
            NotMoved("the OpenCode 2 media repair's totals over every session"),
            Local,
        ),
        (
            "high_water_affected",
            Refused("a restore repair the old runner hasn't finished for the session"),
            Busy("restore_repair_pending"),
        ),
        (
            "harness_agent_session",
            Refused("an OpenCode agent-data record, which only OpenCode sessions have"),
            Busy("legacy_session"),
        ),
        (
            "harness_agent_fence",
            Refused("an agent-data move under way for the session"),
            Local,
        ),
        (
            "harness_shim_message",
            Refused("an older build's message journal, which only OpenCode 1 sessions have"),
            Busy("legacy_session"),
        ),
        (
            "harness_shim_cursor",
            Refused("an older build's message journal, which only OpenCode 1 sessions have"),
            Busy("legacy_session"),
        ),
        (
            "harness_runner_fork",
            Refused("a fork of the session, which only OpenCode 2 sessions serve"),
            Local,
        ),
        (
            "harness_runner_fork_callers",
            Refused("a fork of the session, which only OpenCode 2 sessions serve"),
            Local,
        ),
        (
            "harness_runner_scenario_copy",
            Refused(
                "a scenario copy whose billing boundary belongs to this shared OpenCode 2 server",
            ),
            Busy("scenario_copy"),
        ),
    ]
    };

pub(crate) fn treatment(table: &str) -> Option<Treatment> {
    TABLES
        .iter()
        .find(|(name, _, _)| *name == table)
        .map(|(_, treatment, _)| *treatment)
}

/// What the command copied, or would copy with `--dry-run`, per session.
#[derive(Debug, serde::Serialize)]
pub(crate) struct Report {
    pub dry_run: bool,
    pub runner_from: String,
    pub runner_to: &'static str,
    pub sessions: Vec<Moved>,
}

/// One session's move.
#[derive(Debug, serde::Serialize)]
pub(crate) struct Moved {
    pub session: String,
    pub from_ref: String,
    pub to_ref: String,
    /// The last entry the old runner held, which the target's record names
    /// ([`ImportedCalls::through`]); `None` for a session with no entries.
    pub through: Option<Through>,
    /// The rows copied from each table.
    pub rows: BTreeMap<String, usize>,
}

/// One session to move, as the source holds it.
struct Plan {
    session: String,
    from_ref: String,
    to_ref: String,
    through: Option<Through>,
    rows: BTreeMap<String, usize>,
    /// The counters the session's rows hold, which the target's restore check must count
    /// as handed out, by family.
    counters: BTreeMap<&'static str, u64>,
}

/// The llm-runner session reference of `session` on `harness` hosted by `runner`.
pub(crate) fn session_ref(runner: &str, harness: &str, session: &str) -> String {
    cortexkit_role_llm_runner::session_ref(&cortexkit_role_llm_runner::SessionIdentity {
        runner,
        harness,
        session,
    })
}

pub(crate) fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

pub(crate) fn tables_of(conn: &Connection) -> rusqlite::Result<Vec<String>> {
    conn.prepare(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name",
    )?
    .query_map([], |row| row.get(0))?
    .collect()
}

pub(crate) fn columns_of(conn: &Connection, table: &str) -> rusqlite::Result<Vec<String>> {
    conn.prepare("SELECT name FROM pragma_table_info(?1) ORDER BY cid")?
        .query_map([table], |row| row.get(0))?
        .collect()
}

fn count(conn: &Connection, table: &str, column: &str, value: &str) -> rusqlite::Result<usize> {
    conn.query_row(
        &format!(
            "SELECT COUNT(*) FROM {} WHERE {} = ?1",
            quote(table),
            quote(column)
        ),
        [value],
        |row| read_usize(row, 0),
    )
}

/// Count matches for the runner reference in `session_ref`, `session` and `subject`,
/// and for the host id in `session` and `subject`. Only existing columns are checked.
/// A row matching more than one check contributes more than once.
pub(crate) fn rows_naming(
    conn: &Connection,
    table: &str,
    reference: &str,
    host: &str,
) -> rusqlite::Result<usize> {
    let columns = columns_of(conn, table)?;
    let mut found = 0;
    for column in ["session_ref", "session", "subject"] {
        if columns.iter().any(|name| name == column) {
            found += count(conn, table, column, reference)?;
            if column != "session_ref" {
                found += count(conn, table, column, host)?;
            }
        }
    }
    Ok(found)
}

/// Every migration chain `conn`'s store recorded, with its highest version.
fn chains(conn: &Connection) -> rusqlite::Result<BTreeMap<String, u32>> {
    let recorded: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='cortexkit_schema_version')",
        [],
        |row| row.get(0),
    )?;
    if !recorded {
        return Ok(BTreeMap::new());
    }
    conn.prepare("SELECT namespace, MAX(version) FROM cortexkit_schema_version GROUP BY namespace")?
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect()
}

/// Migration chains an older build recorded and a later build deleted, with the highest
/// version that build wrote. A store kept since then still records them, and their tables
/// hold nothing a moved session needs. `runner_contract` listed the sessions from before
/// llm-runner 0.8 (`harness_runner_pre_0_8`). The 0.8 build dropped it and started on a
/// fresh store, but thalamus-pi's store was kept, so it still records the chain.
const RETIRED_CHAINS: &[(&str, u32)] = &[("runner_contract", 1)];

/// Refuses a store a newer build wrote: one recording a migration chain this build
/// doesn't know, or a version above this build's. A chain this build retired
/// ([`RETIRED_CHAINS`]) is an older build's, not a newer one's.
fn not_ahead(conn: &Connection, which: &str) -> Result<(), String> {
    let known: BTreeMap<&str, u32> = crate::cli::chain_versions()
        .into_iter()
        .chain(crate::store_schema::OLD_CHAINS.map(|(name, version)| (name, version as u32)))
        .chain(RETIRED_CHAINS.iter().copied())
        .collect();
    for (namespace, version) in chains(conn).map_err(|e| format!("{which} store: {e}"))? {
        match known.get(namespace.as_str()) {
            Some(own) if version <= *own => {}
            Some(own) => {
                return Err(format!(
                    "the {which} store records {namespace} version {version}, newer than this build's {own}"
                ))
            }
            None => {
                return Err(format!(
                    "the {which} store records the migration chain {namespace}, which this build doesn't know"
                ))
            }
        }
    }
    Ok(())
}

/// Every `{"$part": <digest>}` reference in `value`.
fn part_digests(value: &Value, found: &mut BTreeSet<String>) {
    match value {
        Value::Object(object) => {
            if object.len() == 1 {
                if let Some(Value::String(digest)) = object.get("$part") {
                    found.insert(digest.clone());
                    return;
                }
            }
            object.values().for_each(|value| part_digests(value, found));
        }
        Value::Array(items) => items.iter().for_each(|value| part_digests(value, found)),
        _ => {}
    }
}

/// The session record moved under `to`: its `launch.session_ref` is the new reference,
/// an owner the old runner recorded for itself is this module, and the calls it held are
/// recorded as imported from `runner_from` up to `through`. Media replacements belong
/// to the sending session's renders and are not moved.
pub(crate) fn moved_record(
    raw: &str,
    from: &str,
    to: &str,
    runner_from: &str,
    through: Option<Through>,
) -> Result<String, String> {
    let mut record: Value =
        serde_json::from_str(raw).map_err(|e| format!("the session record isn't JSON: {e}"))?;
    if record["launch"]["session_ref"] != from {
        return Err(format!(
            "the session record's launch names session {}, not {from}",
            record["launch"]["session_ref"]
        ));
    }
    record["launch"]["session_ref"] = Value::String(to.into());
    if let Some(record) = record.as_object_mut() {
        record.remove("media_notes");
    }
    let principal = &mut record["owner"]["principal"];
    if principal["kind"] == "reserved" && principal["module_id"] == runner_from {
        principal["module_id"] = Value::String(crate::MODULE_ID.into());
    }
    if let Some(through) = through {
        let imported = ImportedCalls {
            carrier: runner_from.into(),
            through: Some(through),
            keys: BTreeMap::new(),
        };
        let imported = serde_json::to_value(imported).map_err(|e| e.to_string())?;
        match record.get_mut("imported_calls") {
            Some(Value::Array(imports)) => imports.push(imported),
            Some(other) if !other.is_null() => {
                return Err("the session record's imported calls aren't a list".into())
            }
            _ => record["imported_calls"] = Value::Array(vec![imported]),
        }
    }
    serde_json::to_string(&record).map_err(|e| e.to_string())
}

/// A session event body moved under `to`: its top-level `session_ref` member is the new
/// reference, and every other byte is as it was. A body without a `session_ref` (the
/// module's step hints carry none) is copied as it is; one naming another session is
/// refused.
pub(crate) fn moved_event_body(body: &str, from: &str, to: &str) -> Result<String, String> {
    let parsed: Value =
        serde_json::from_str(body).map_err(|e| format!("an event body isn't JSON: {e}"))?;
    match parsed.get("session_ref") {
        None => Ok(body.to_owned()),
        Some(named) if named == from => {
            let member =
                |reference: &str| format!("\"session_ref\":{}", Value::String(reference.into()));
            if body.matches(&member(from)).count() != 1 {
                return Err("an event body doesn't name its session exactly once".into());
            }
            let rewritten = body.replacen(&member(from), &member(to), 1);
            let mut expected = parsed;
            expected["session_ref"] = Value::String(to.into());
            let reparsed: Value = serde_json::from_str(&rewritten).map_err(|e| e.to_string())?;
            if reparsed != expected {
                return Err("an event body's session member couldn't be rewritten alone".into());
            }
            Ok(rewritten)
        }
        Some(other) => Err(format!(
            "an event body of the session names session {other}"
        )),
    }
}

fn sha256(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    format!("{:x}", Sha256::digest(bytes))
}

/// Read the source store: what each session's move copies, or the refusal.
fn plan(src: &Connection, args: &Args) -> Result<Vec<Plan>, String> {
    let tables = tables_of(src).map_err(|e| format!("source store: {e}"))?;
    let mut plans = Vec::new();
    for session in &args.sessions {
        let from_ref = session_ref(&args.runner_from, &args.harness, session);
        let to_ref = session_ref(crate::MODULE_ID, &args.harness, session);
        let refuse = |why: String| format!("session {session}: {why}");
        let sql = |e: rusqlite::Error| refuse(format!("source store: {e}"));
        let raw: String = src
            .query_row(
                "SELECT record FROM harness_runner_session WHERE session_ref=?1",
                [&from_ref],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql)?
            .ok_or_else(|| {
                refuse(format!(
                    "the source store holds no session {from_ref} of {} on {}",
                    args.harness, args.runner_from
                ))
            })?;
        let record: Value = serde_json::from_str(&raw)
            .map_err(|e| refuse(format!("the session record isn't JSON: {e}")))?;
        if record["harness"] != args.harness.as_str() {
            return Err(refuse(format!(
                "the session's harness is {}, not {}",
                record["harness"], args.harness
            )));
        }
        let retired: bool = src
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM runner_retention WHERE session=?1 AND retired<>0)",
                [&from_ref],
                |row| row.get(0),
            )
            .optional()
            .unwrap_or(None)
            .unwrap_or(false);
        if !record["expired_at"].is_null() || retired {
            return Err(refuse(
                "the session's lifetime ended on the old runner".into(),
            ));
        }
        let has = |table: &str| tables.iter().any(|name| name == table);
        // A call still out has its late result delivered to the runner that sent it,
        // which the moved session no longer reads.
        let out: Vec<String> = if !has("harness_runner_tool_call") {
            Vec::new()
        } else {
            src
            .prepare("SELECT call_key FROM harness_runner_tool_call WHERE session_ref=?1 AND state IN ('dispatched','held') ORDER BY call_key")
            .and_then(|mut statement| {
                statement
                    .query_map([&from_ref], |row| row.get(0))?
                    .collect()
            })
            .map_err(sql)?
        };
        if !out.is_empty() {
            return Err(refuse(format!(
                "tool calls are still dispatched or held: {}",
                out.join(", ")
            )));
        }
        let owed: Vec<String> = if !has("harness_runner_yielded_call") {
            Vec::new()
        } else {
            src
            .prepare("SELECT call_key FROM harness_runner_yielded_call WHERE session_ref=?1 AND noticed_at IS NULL ORDER BY call_key")
            .and_then(|mut statement| {
                statement
                    .query_map([&from_ref], |row| row.get(0))?
                    .collect()
            })
            .map_err(sql)?
        };
        if !owed.is_empty() {
            return Err(refuse(format!(
                "handed-back calls still owe the session a notice: {}",
                owed.join(", ")
            )));
        }
        let mut rows = BTreeMap::new();
        for table in &tables {
            let held = match treatment(table) {
                Some(Treatment::NotMoved(_) | Treatment::SessionParts) => 0,
                Some(Treatment::Refused(why)) => {
                    let held = rows_naming(src, table, &from_ref, session).map_err(sql)?;
                    if held > 0 {
                        return Err(refuse(format!("{table} holds rows for it: {why}")));
                    }
                    0
                }
                Some(Treatment::RetentionFence) => {
                    count(src, table, "session", &from_ref).map_err(sql)?
                }
                Some(Treatment::HostSession { .. }) => {
                    count(src, table, "session", session).map_err(sql)?
                }
                Some(
                    Treatment::SessionRef
                    | Treatment::SessionRecord
                    | Treatment::EventBodies
                    | Treatment::ByTrigger,
                ) => count(src, table, "session_ref", &from_ref).map_err(sql)?,
                None => {
                    let held = rows_naming(src, table, &from_ref, session).map_err(sql)?;
                    if held > 0 {
                        return Err(refuse(format!(
                            "{table} holds {held} rows for it, and move-sessions doesn't know how to move that table"
                        )));
                    }
                    0
                }
            };
            if held > 0 {
                rows.insert(table.clone(), held);
            }
        }
        let through: Option<Through> = src
            .query_row(
                "SELECT (SELECT mid FROM harness_runner_message_index WHERE session_ref=?1 ORDER BY ordinal DESC LIMIT 1), \
                 MAX(ordinal), MAX(written_at) FROM harness_runner_message_index WHERE session_ref=?1",
                [&from_ref],
                |row| {
                    Ok(match (row.get::<_, Option<String>>(0)?, read_optional_u64(row, 1)?, read_optional_u64(row, 2)?) {
                        (Some(mid), Some(ordinal), Some(written_at)) => Some(Through { mid, ordinal, written_at }),
                        _ => None,
                    })
                },
            )
            .map_err(sql)?;
        let number = |member: &str| record[member].as_u64().unwrap_or(0);
        // The newest WAL position is unchanged when maintenance prunes old event batches.
        // Positions start at one, so this admits at least as much as counting the batches.
        let event_batches: u64 = src
            .query_row(
                "SELECT COALESCE(MAX(wal_seq),0) FROM harness_runner_event WHERE session_ref=?1",
                [&from_ref],
                |row| read_u64(row, 0),
            )
            .map_err(sql)?;
        let adapter_sequence: u64 = src
            .query_row(
                "SELECT COALESCE(SUM(json_extract(checkpoint,'$.sequence')),0) FROM harness_adapter_checkpoint \
                 WHERE session=?1 AND json_type(checkpoint,'$.sequence')='integer'",
                [session],
                |row| read_u64(row, 0),
            )
            .optional()
            .unwrap_or(None)
            .unwrap_or(0);
        let counters = BTreeMap::from([
            (
                thalamus_high_water::LINEAGES.name,
                number("lineage_no") + number("lineage_generation") + number("history_version"),
            ),
            (crate::high_water::RENDERS.name, number("render_seq")),
            (crate::high_water::EVENT_LOG.name, event_batches),
            (
                thalamus_harness::high_water::SESSION_EVENT.name,
                adapter_sequence,
            ),
        ]);
        plans.push(Plan {
            session: session.clone(),
            from_ref,
            to_ref,
            through,
            rows,
            counters,
        });
    }
    Ok(plans)
}

/// Refuses a target that already holds any moved session, or lacks a column a copied
/// table has in the source.
fn check_target(src: &Connection, target: &Connection, plans: &[Plan]) -> Result<(), String> {
    // A session's history version is raised once when a build shows stored messages
    // differently (`runner::store::display_rules`). Under other rules in the target, a
    // moved session would keep a version that no longer says how its messages are shown.
    let rules = |conn: &Connection, which: &str| -> Result<Option<i64>, String> {
        conn.query_row(
            "SELECT applied FROM harness_runner_display_rules",
            [],
            |row| row.get(0),
        )
        .optional()
        .or_else(|error| match error {
            rusqlite::Error::SqliteFailure(_, Some(ref message))
                if message.starts_with("no such table") =>
            {
                Ok(None)
            }
            error => Err(error),
        })
        .map_err(|e| format!("{which} store: {e}"))
    };
    let (from, to) = (rules(src, "source")?, rules(target, "target")?);
    if from != to {
        return Err(format!(
            "the source store was last served under display rules {from:?} and the target under {to:?}; start this build on the target once first, and move only from a store served under the same rules"
        ));
    }
    for plan in plans {
        for (table, treatment, _) in TABLES {
            let column = match treatment {
                Treatment::Refused(why) => {
                    if rows_naming(target, table, &plan.to_ref, &plan.session)
                        .map_err(|e| format!("target store: {e}"))?
                        > 0
                    {
                        return Err(format!(
                            "session {}: the target store already holds {} in {table}: {why}",
                            plan.session, plan.to_ref
                        ));
                    }
                    continue;
                }
                Treatment::RetentionFence => "session",
                Treatment::SessionRef
                | Treatment::SessionRecord
                | Treatment::EventBodies
                | Treatment::ByTrigger => "session_ref",
                _ => continue,
            };
            let exists = !columns_of(target, table)
                .map_err(|e| format!("target store: {e}"))?
                .is_empty();
            if exists
                && count(target, table, column, &plan.to_ref)
                    .map_err(|e| format!("target store: {e}"))?
                    > 0
            {
                return Err(format!(
                    "session {}: the target store already holds {} in {table}",
                    plan.session, plan.to_ref
                ));
            }
        }
        for table in plan.rows.keys() {
            let target_columns =
                columns_of(target, table).map_err(|e| format!("target store: {e}"))?;
            for column in columns_of(src, table).map_err(|e| format!("source store: {e}"))? {
                if !target_columns.contains(&column) {
                    return Err(format!(
                        "the target store's {table} has no column {column}; start this build on it once first"
                    ));
                }
            }
        }
    }
    Ok(())
}

/// The rows of `table` whose `column` is `value`, with their column names.
fn read_rows(
    src: &Connection,
    table: &str,
    column: &str,
    value: &str,
) -> rusqlite::Result<(Vec<String>, Vec<Vec<Sql>>)> {
    let columns = columns_of(src, table)?;
    let list = columns
        .iter()
        .map(|c| quote(c))
        .collect::<Vec<_>>()
        .join(",");
    let mut statement = src.prepare(&format!(
        "SELECT {list} FROM {} WHERE {} = ?1",
        quote(table),
        quote(column)
    ))?;
    let rows = statement
        .query_map([value], |row| {
            (0..columns.len()).map(|i| row.get::<_, Sql>(i)).collect()
        })?
        .collect::<rusqlite::Result<Vec<Vec<Sql>>>>()?;
    Ok((columns, rows))
}

fn insert(
    tx: &Connection,
    table: &str,
    columns: &[String],
    rows: &[Vec<Sql>],
    or_ignore: bool,
) -> rusqlite::Result<usize> {
    let list = columns
        .iter()
        .map(|c| quote(c))
        .collect::<Vec<_>>()
        .join(",");
    let marks = (1..=columns.len())
        .map(|i| format!("?{i}"))
        .collect::<Vec<_>>()
        .join(",");
    let mut statement = tx.prepare(&format!(
        "INSERT {}INTO {} ({list}) VALUES ({marks})",
        if or_ignore { "OR IGNORE " } else { "" },
        quote(table)
    ))?;
    let mut inserted = 0;
    for row in rows {
        inserted += statement.execute(rusqlite::params_from_iter(row.iter()))?;
    }
    Ok(inserted)
}

fn position(columns: &[String], name: &str) -> rusqlite::Result<usize> {
    columns
        .iter()
        .position(|column| column == name)
        .ok_or(rusqlite::Error::InvalidColumnName(name.into()))
}

fn text(value: &Sql) -> Option<&str> {
    match value {
        Sql::Text(text) => Some(text),
        _ => None,
    }
}

/// Why the copy was refused, found inside the target's write transaction.
#[derive(Debug)]
struct Refused(String);

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Refused {}

/// A refusal found inside the target's write transaction, which rolls it back.
fn refusal(why: String) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(Refused(why)))
}

/// Copy one session's rows into the target, inside its write transaction.
fn copy(
    src: &Connection,
    tx: &rusqlite::Transaction<'_>,
    args: &Args,
    plan: &Plan,
) -> rusqlite::Result<()> {
    let (from, to) = (plan.from_ref.as_str(), plan.to_ref.as_str());
    let tables: Vec<&str> = TABLES
        .iter()
        .map(|(name, _, _)| *name)
        .filter(|name| plan.rows.contains_key(*name))
        .collect();
    for table in tables {
        let Some(treatment) = treatment(table) else {
            continue;
        };
        match treatment {
            Treatment::SessionRecord => {
                let (columns, mut rows) = read_rows(src, table, "session_ref", from)?;
                let (key, record) = (
                    position(&columns, "session_ref")?,
                    position(&columns, "record")?,
                );
                let mut parts = BTreeSet::new();
                for row in &mut rows {
                    let raw = text(&row[record]).ok_or(rusqlite::Error::InvalidQuery)?;
                    let moved =
                        moved_record(raw, from, to, &args.runner_from, plan.through.clone())
                            .map_err(refusal)?;
                    part_digests(
                        &serde_json::from_str(&moved).map_err(|e| refusal(e.to_string()))?,
                        &mut parts,
                    );
                    row[record] = Sql::Text(moved);
                    row[key] = Sql::Text(to.into());
                }
                insert(tx, table, &columns, &rows, false)?;
                copy_parts(src, tx, parts)?;
            }
            Treatment::EventBodies => {
                let (columns, mut rows) = read_rows(src, table, "session_ref", from)?;
                let (key, event_key, body, digest) = (
                    position(&columns, "session_ref")?,
                    position(&columns, "event_key")?,
                    position(&columns, "body")?,
                    position(&columns, "digest")?,
                );
                for row in &mut rows {
                    let old = text(&row[body]).ok_or(rusqlite::Error::InvalidQuery)?;
                    let moved = moved_event_body(old, from, to).map_err(refusal)?;
                    // An event's key names its session first (`session_events::Notice`).
                    let named = text(&row[event_key])
                        .and_then(|key| key.strip_prefix(&format!("{from}:")))
                        .map(str::to_owned)
                        .ok_or_else(|| refusal("an event key doesn't name its session".into()))?;
                    row[event_key] = Sql::Text(format!("{to}:{named}"));
                    // A step hint is stored with no digest; every other body with its own.
                    if text(&row[digest]).is_some_and(|digest| !digest.is_empty()) {
                        row[digest] = Sql::Text(sha256(moved.as_bytes()));
                    }
                    row[body] = Sql::Text(moved);
                    row[key] = Sql::Text(to.into());
                }
                insert(tx, table, &columns, &rows, false)?;
            }
            Treatment::SessionRef | Treatment::RetentionFence => {
                let column = if treatment == Treatment::RetentionFence {
                    "session"
                } else {
                    "session_ref"
                };
                let (columns, mut rows) = read_rows(src, table, column, from)?;
                let key = position(&columns, column)?;
                for row in &mut rows {
                    row[key] = Sql::Text(to.into());
                }
                insert(tx, table, &columns, &rows, false)?;
            }
            Treatment::HostSession { sequence } => {
                let (mut columns, mut rows) = read_rows(src, table, "session", &plan.session)?;
                // A store-wide sequence is the target's to hand out.
                if let Some(sequence) = sequence {
                    let at = position(&columns, sequence)?;
                    columns.remove(at);
                    for row in &mut rows {
                        row.remove(at);
                    }
                }
                insert(tx, table, &columns, &rows, false)?;
            }
            Treatment::ByTrigger => {
                // The trigger ran while copying the owning table. Compare the number of
                // rows it made with the number in the source.
                let made = count(tx, table, "session_ref", to)?;
                if made != plan.rows[table] {
                    return Err(refusal(format!(
                        "{table} has {made} rows for the moved session, the source {}",
                        plan.rows[table]
                    )));
                }
            }
            Treatment::SessionParts | Treatment::NotMoved(_) | Treatment::Refused(_) => {}
        }
    }
    Ok(())
}

/// Copy the record parts `digests` names, and the parts they name in turn, that the
/// target doesn't hold yet. A part is addressed by its content, so one the target holds
/// is the same part.
fn copy_parts(
    src: &Connection,
    tx: &rusqlite::Transaction<'_>,
    mut digests: BTreeSet<String>,
) -> rusqlite::Result<()> {
    let mut done = BTreeSet::new();
    while let Some(digest) = digests.pop_first() {
        if !done.insert(digest.clone()) {
            continue;
        }
        let (columns, rows) = read_rows(src, "harness_runner_session_part", "digest", &digest)?;
        let [row] = rows.as_slice() else {
            return Err(refusal(format!(
                "the source store holds no record part {digest}"
            )));
        };
        let json = text(&row[position(&columns, "json")?])
            .ok_or(rusqlite::Error::InvalidQuery)?
            .to_owned();
        if sha256(json.as_bytes()) != digest {
            return Err(refusal(format!(
                "record part {digest} doesn't match its digest"
            )));
        }
        let mut nested = BTreeSet::new();
        part_digests(
            &serde_json::from_str(&json).map_err(|e| refusal(e.to_string()))?,
            &mut nested,
        );
        digests.extend(nested.into_iter().filter(|d| !done.contains(d)));
        insert(tx, "harness_runner_session_part", &columns, &rows, true)?;
    }
    Ok(())
}

fn open_source(path: &Path) -> Result<Connection, String> {
    if !path.is_file() {
        return Err(format!("{} isn't a store file", path.display()));
    }
    Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(|e| format!("source store {}: {e}", path.display()))
}

/// The storage namespace the target store records for its owner (`cortexkit_owner`). The
/// store refuses to open under any other as an ownership mismatch, and it isn't the same
/// everywhere: the daemon's descriptor names `default` for this module's live store.
/// A store another module owns is refused here, before anything is opened for writing.
fn recorded_namespace(path: &Path) -> Result<String, crate::Error> {
    let conn = open_source(path)?;
    let (module, namespace): (String, String) = conn
        .query_row(
            "SELECT module_id, storage_namespace FROM cortexkit_owner",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(|e| format!("target store {}: no recorded owner: {e}", path.display()))?;
    if module != crate::MODULE_ID {
        return Err(format!(
            "target store {} belongs to {module}, not {}",
            path.display(),
            crate::MODULE_ID
        )
        .into());
    }
    Ok(namespace)
}

/// Move `args.sessions` from `args.from` into `args.to`, or with `args.dry_run` only
/// report what would be copied.
pub(crate) fn move_sessions(args: &Args) -> Result<Report, crate::Error> {
    let same = match (args.from.canonicalize(), args.to.canonicalize()) {
        (Ok(from), Ok(to)) => from == to,
        _ => false,
    };
    if same {
        return Err("--from and --to name the same store".into());
    }
    let src = open_source(&args.from)?;
    not_ahead(&src, "source")?;
    let plans = plan(&src, args)?;
    if args.dry_run {
        let target = open_source(&args.to)?;
        not_ahead(&target, "target")?;
        check_target(&src, &target, &plans)?;
    } else {
        write(&src, args, &plans)?;
    }
    Ok(Report {
        dry_run: args.dry_run,
        runner_from: args.runner_from.clone(),
        runner_to: crate::MODULE_ID,
        sessions: plans
            .into_iter()
            .map(|plan| Moved {
                session: plan.session,
                from_ref: plan.from_ref,
                to_ref: plan.to_ref,
                through: plan.through,
                rows: plan.rows,
            })
            .collect(),
    })
}

/// Open the target the way the module does (under its writer lease, with its removals
/// journal and its restore check), copy every session in one write transaction, and
/// close the restore check as a clean stop does.
fn write(src: &Connection, args: &Args, plans: &[Plan]) -> Result<(), crate::Error> {
    use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
    if !args.to.is_file() {
        return Err(format!("{} isn't a store file", args.to.display()).into());
    }
    let descriptor = StorageDescriptor {
        module_id: crate::MODULE_ID.into(),
        storage_namespace: recorded_namespace(&args.to)?,
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: args.to.display().to_string(),
        },
    };
    let store =
        Arc::new(crate::removals::open(&descriptor).map_err(|e| crate::removals::describe(&e))?);
    store
        .with_read(|conn| Ok(not_ahead(conn, "target")))?
        .map_err(crate::Error::from)?;
    let high_water = crate::high_water::open(store.clone(), &args.to)?;
    let refused = std::cell::RefCell::new(None);
    let written = store.with_conn_fenced(|tx| {
        let result = (|| {
            check_target(src, tx, plans).map_err(refusal)?;
            for plan in plans {
                copy(src, tx, args, plan)?;
                for (family, n) in &plan.counters {
                    high_water
                        .admit(tx, family, *n)
                        .map_err(|e| refusal(format!("restore check: {e}")))?;
                }
            }
            Ok(())
        })();
        if let Err(rusqlite::Error::ToSqlConversionFailure(why)) = &result {
            if let Some(why) = why.downcast_ref::<Refused>() {
                *refused.borrow_mut() = Some(why.0.clone());
            }
        }
        result
    });
    let closed = high_water.close();
    match (written, refused.into_inner()) {
        (Err(_), Some(why)) => return Err(why.into()),
        (Err(error), None) => return Err(error.into()),
        (Ok(()), _) => {}
    }
    closed?;
    Ok(())
}

#[cfg(test)]
mod tests;
