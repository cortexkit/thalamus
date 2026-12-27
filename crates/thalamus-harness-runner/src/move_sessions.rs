//! How a session's rows in the runner store are treated when the session moves: the table
//! classification both the offline `move-sessions` command (in the module) and a computer
//! move's runner snapshot use, and the queries they share.
use crate::sqlite_integer::read_usize;
use rusqlite::Connection;

/// How the command treats one table of a store.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Treatment {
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
pub enum SnapshotTreatment {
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
pub const TABLES: &[(&str, Treatment, SnapshotTreatment)] =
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
        ("thalamus_import_preparation", NotMoved("local import preparations"), Local),
        ("thalamus_import_pending_cleanup", NotMoved("local import staging cleanup"), Local),
        ("thalamus_import_deletion", NotMoved("local import source deletion counts"), Local),
        ("thalamus_import_pending_release", NotMoved("local import release cleanup"), Local),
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
        ("thalamus_block_order", NotMoved("live display order on the source runner"), Local),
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
        ("harness_runner_tool_result", SessionRef, Keep),
        ("harness_runner_call_times", SessionRef, Keep),
        ("harness_runner_tool_call", SessionRef, Local),
        ("harness_runner_pre_tool", SessionRef, Local),
        ("harness_runner_post_tool", SessionRef, Local),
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
        (
            "harness_runner_closed_part",
            NotMoved("sealed files in the source module's folder"),
            Local,
        ),
        // Without the source's sealed files the target can't read what they alone hold.
        (
            "harness_runner_closed_session",
            Refused("its closed messages are in the source module's sealed files"),
            Local,
        ),
        // What stood beside messages that came from another harness. A read of them answers
        // from here wherever the session goes.
        ("harness_runner_moved_message", SessionRef, Keep),
        // The other computer makes these from the two tables of moved messages.
        ("harness_runner_client_message", SessionRef, Local),
        // Without its rows a step would show other parts than the ones its readers have.
        ("harness_runner_step_picture", SessionRef, Keep),
        // Names that only the readers on this computer have seen.
        ("harness_runner_live_name", SessionRef, Local),
        (
            "harness_runner_sealed_move",
            NotMoved("harness moves with sealed parts at the source module"),
            Local,
        ),
        (
            "harness_runner_sealed_package",
            NotMoved("packages in the source module's folder"),
            Local,
        ),
        (
            "harness_runner_sealed_reply",
            NotMoved("the source module's answers to move calls"),
            Local,
        ),
        (
            "harness_runner_restored_session",
            NotMoved("sessions restored on this computer"),
            Local,
        ),
        (
            "harness_runner_stopped_step",
            NotMoved("finalized facts for step events and payer rows owned by the source"),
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
        ("harness_runner_payer_pending_run", SessionRef, Local),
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
        (
            "harness_runner_journal_position",
            NotMoved("the position belongs to the source session-ref container"),
            Local,
        ),
        (
            "harness_runner_bring_back",
            Refused("the session's harness data are still being brought back from the backup"),
            Busy("session_restoring"),
        ),
        (
            "harness_runner_bring_back_owed",
            NotMoved("the source's own start after a restore"),
            Local,
        ),
        (
            "harness_runner_stream_version",
            NotMoved("the noted version belongs to the source session-ref container"),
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

pub fn treatment(table: &str) -> Option<Treatment> {
    TABLES
        .iter()
        .find(|(name, _, _)| *name == table)
        .map(|(_, treatment, _)| *treatment)
}

/// The llm-runner session reference of `session` on `harness` hosted by `runner`.
pub fn session_ref(runner: &str, harness: &str, session: &str) -> String {
    cortexkit_role_llm_runner::session_ref(&cortexkit_role_llm_runner::SessionIdentity {
        runner,
        harness,
        session,
    })
}

pub fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

pub fn tables_of(conn: &Connection) -> rusqlite::Result<Vec<String>> {
    conn.prepare(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name",
    )?
    .query_map([], |row| row.get(0))?
    .collect()
}

pub fn columns_of(conn: &Connection, table: &str) -> rusqlite::Result<Vec<String>> {
    conn.prepare("SELECT name FROM pragma_table_info(?1) ORDER BY cid")?
        .query_map([table], |row| row.get(0))?
        .collect()
}

/// The rows of `table` whose `column` holds `value`.
pub fn count(conn: &Connection, table: &str, column: &str, value: &str) -> rusqlite::Result<usize> {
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
pub fn rows_naming(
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
