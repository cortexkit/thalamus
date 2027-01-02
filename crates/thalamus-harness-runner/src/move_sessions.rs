//! How a session's rows in the runner store are treated when the session moves: the table
//! classification both the offline `move-sessions` command (in the module) and a computer
//! move's runner snapshot use, and the queries they share.
use crate::sqlite_integer::read_usize;
use rusqlite::Connection;

pub mod carry;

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

/// How a row follows a chat that stays on the same computer during restore.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CarryTreatment {
    Ref,
    Where(&'static str),
    Numbered(&'static str, &'static str),
    Callback,
    Content,
    Trigger,
    Leave(&'static str),
}

/// The two move paths and the restore classify every runner store table here.
pub const TABLES: &[(&str, Treatment, CarryTreatment, SnapshotTreatment)] = {
    use CarryTreatment::*;
    use SnapshotTreatment::*;
    use Treatment::*;
    &[
        ("harness_runner_session", SessionRecord, Ref, Session),
        ("runner_move_cut", NotMoved("the source's agent-data cut state"), Where("t.cut_id IN (SELECT cut_id FROM {db}.runner_move_freeze WHERE session_ref=c.ref)"), Local),
        ("runner_move_reply", NotMoved("the source's agent-data replies"), Where("t.cut_id IN (SELECT cut_id FROM {db}.runner_move_freeze WHERE session_ref=c.ref)"), Local),
        ("thalamus_import_receipt", NotMoved("local import replies"), Where("t.request_key IN (SELECT request_key FROM {db}.thalamus_import_claim WHERE session_ref_new=c.ref)"), Local),
        ("thalamus_import_claim", NotMoved("local import staging"), Where("t.session_ref_new=c.ref"), Local),
        ("thalamus_import_installed", NotMoved("local import records and files"), Where("t.session_ref_new=c.ref"), Local),
        ("thalamus_import_range", NotMoved("local import numbering ranges"), Where("t.session_ref_new=c.ref"), Local),
        ("thalamus_import_preparation", NotMoved("local import preparations"), Leave("unattached source preparations are not installed chats"), Local),
        ("thalamus_import_pending_cleanup", NotMoved("local import staging cleanup"), Leave("staging cleanup follows the import, not an installed chat"), Local),
        ("thalamus_import_deletion", NotMoved("local import source deletion counts"), Where("t.harness=c.harness AND t.session=c.session"), Local),
        ("thalamus_import_pending_release", NotMoved("local import release cleanup"), Where("t.session_ref_new=c.ref"), Local),
        ("runner_move_receive", Refused("a staged computer import"), Ref, Local),
        (
            "runner_move_freeze",
            Refused("the session is frozen for an agent-data cut"),
            // A snapshot is taken under its own freeze, which stays on the source.
            Ref,
            Local,
        ),
        ("runner_retention", RetentionFence, Where("t.session=c.ref"), Keep),
        ("harness_runner_session_part", SessionParts, Content, Local),
        ("harness_runner_pending_import", Refused("a pending computer import"), Ref, Local),
        ("harness_runner_imported_display", SessionRef, Ref, Keep),
        ("harness_runner_imported_media", SessionRef, Ref, Keep),
        ("harness_runner_send", SessionRef, Ref, Display),
        ("harness_send_notice_position", SessionRef, Ref, Local),
        ("harness_send_notice_sequence", SessionRef, Ref, Local),
        ("harness_runner_run", SessionRef, Ref, Display),
        ("harness_runner_adopt", SessionRef, Ref, Local),
        ("harness_runner_event", SessionRef, Ref, Local),
        // Tool major-change rows in the same cursor order as the event log above.
        ("harness_runner_tool_change", SessionRef, Ref, Local),
        ("harness_runner_tool_catalog", SessionRef, Ref, Local),
        ("harness_runner_tool_catalog_install", SessionRef, Ref, Busy("tool_install_pending")),
        ("harness_runner_tool_catalog_ready", SessionRef, Ref, Local),
        ("harness_runner_tool_catalog_probe", SessionRef, Ref, Local),
        ("harness_runner_tombstone", SessionRef, Ref, Local),
        ("harness_runner_system", SessionRef, Ref, Local),
        ("harness_runner_lineage", SessionRef, Ref, Keep),
        ("harness_runner_run_summary", SessionRef, Ref, Keep),
        ("harness_runner_crash_edit", SessionRef, Ref, Keep),
        ("harness_runner_entry", SessionRef, Ref, Entry),
        ("harness_runner_entry_part", SessionRef, Ref, Keep),
        ("harness_runner_entry_fact", SessionRef, Ref, Local),
        ("thalamus_block_order", NotMoved("live display order on the source runner"), Ref, Local),
        ("harness_runner_entry_media", SessionRef, Ref, Keep),
        ("harness_runner_transition", SessionRef, Ref, Keep),
        ("harness_runner_history_rewrite", SessionRef, Ref, Keep),
        ("harness_runner_landing_intent", SessionRef, Ref, Busy("send_queued")),
        ("harness_runner_content_source", SessionRef, Ref, Local),
        ("harness_runner_window", SessionRef, Ref, Keep),
        ("harness_runner_message_index", SessionRef, Ref, Keep),
        ("harness_runner_message_numbers", SessionRef, Ref, Keep),
        // How far the fill of the rows above got, so the target resumes it.
        ("harness_runner_number_fill", SessionRef, Ref, Keep),
        // The stretches whose numbers can't be placed, fixed for the session's life.
        ("harness_runner_number_unknown", SessionRef, Ref, Keep),
        ("harness_runner_window_tag", SessionRef, Ref, Keep),
        ("harness_runner_window_transport", SessionRef, Ref, Keep),
        ("harness_runner_window_view", SessionRef, Ref, Keep),
        ("harness_runner_mid_owner", SessionRef, Ref, Keep),
        ("harness_runner_call", SessionRef, Ref, Display),
        ("harness_runner_native_pending", SessionRef, Ref, Busy("call_pending")),
        ("harness_runner_live_call", SessionRef, Ref, Busy("call_pending")),
        ("harness_runner_run_steer", SessionRef, Ref, Local),
        ("harness_runner_call_cursor", SessionRef, Ref, Local),
        ("harness_runner_resync", SessionRef, Ref, Busy("resync_pending")),
        ("harness_runner_retired_source", SessionRef, Ref, Keep),
        ("harness_runner_cleanup", SessionRef, Ref, Busy("cleanup_pending")),
        ("harness_runner_retirement_erase", Refused("session content erasure is pending"), Ref, Local),
        ("harness_runner_user_command", SessionRef, Ref, Local),
        ("harness_runner_media", SessionRef, Ref, Keep),
        // Portable snapshots carry the ordinal in their session member.
        ("harness_runner_media_boundary", SessionRef, Ref, Local),
        ("harness_runner_upload", SessionRef, Ref, Local),
        ("harness_runner_upload_chunk", SessionRef, Ref, Local),
        ("harness_runner_upload_send", SessionRef, Ref, Local),
        ("harness_runner_upload_digest", SessionRef, Ref, Local),
        ("harness_runner_usage_step", SessionRef, Ref, Local),
        ("harness_runner_session_usage", SessionRef, Ref, Local),
        ("harness_runner_model_digest", SessionRef, Ref, Local),
        ("harness_runner_call_dispatch", SessionRef, Ref, Keep),
        ("harness_runner_tool_result", SessionRef, Ref, Keep),
        ("harness_runner_call_times", SessionRef, Ref, Keep),
        ("harness_runner_tool_call", SessionRef, Ref, Local),
        ("harness_runner_late_dispatch_epoch", SessionRef, Ref, Local),
        ("harness_runner_pre_tool", SessionRef, Ref, Local),
        ("harness_runner_post_tool", SessionRef, Ref, Local),
        ("harness_runner_yielded_call", SessionRef, Ref, Local),
        ("harness_runner_signed_floor", SessionRef, Ref, Keep),
        // The provider notices the session already took, so a moved session isn't told of
        // a background command's completion a second time.
        ("harness_runner_provider_notice_key", SessionRef, Ref, Keep),
        ("harness_runner_offered_tools", SessionRef, Ref, Local),
        ("harness_runner_stop_all", SessionRef, Ref, Local),
        ("harness_runner_request_answers", SessionRef, Ref, Local),
        ("harness_runner_step_refusals", SessionRef, Ref, Local),
        ("harness_runner_run_request_facts", SessionRef, Ref, Local),
        ("harness_runner_report_acks", SessionRef, Ref, Local),
        // The old module owns the routing grants and the order of its observation outbox.
        // A run on the target obtains its own grants.
        (
            "harness_runner_routing_admissions",
            NotMoved("open grants against the source module's routing identity"),
            Leave("the restored router does not own those grants"),
            Local,
        ),
        // The source module releases its own budget holds and keeps the facts of the
        // steps it sent under them. A run on the target places and prices its own.
        (
            "harness_runner_budget_release",
            NotMoved("pending releases of the source module's budget holds"),
            Leave("the restored spending tracker does not own those holds"),
            Local,
        ),
        // Only the module that filed an approval can take it back.
        (
            "harness_runner_card_withdrawal",
            NotMoved("approvals of ended runs that the source module still has to withdraw"),
            Leave("the restored spending tracker did not file those approvals"),
            Local,
        ),
        // Asked anew where the chat goes on, and no fact of any chat.
        (
            "harness_runner_limits_word",
            NotMoved("what the source module last heard about spending limits"),
            Leave("the spending tracker there says it again"),
            Local,
        ),
        // Decided once for the whole store, by the version that opened it before.
        (
            "harness_runner_own_signs",
            NotMoved("what an undo of the source's update can read"),
            Leave("the module there decided it for its own store"),
            Local,
        ),
        (
            "harness_runner_held_step",
            NotMoved("step facts under the source module's budget holds"),
            Ref,
            Local,
        ),
        (
            "harness_runner_closed_part",
            NotMoved("sealed files in the source module's folder"),
            Where("t.part IN (SELECT part FROM {db}.harness_runner_closed_session WHERE session_ref=c.ref)"),
            Local,
        ),
        // Without the source's sealed files the target can't read what they alone hold.
        (
            "harness_runner_closed_session",
            Refused("its closed messages are in the source module's sealed files"),
            Ref,
            Local,
        ),
        // What stood beside messages that came from another harness. A read of them answers
        // from here wherever the session goes.
        ("harness_runner_moved_message", SessionRef, Ref, Keep),
        // The other computer makes these from the two tables of moved messages.
        ("harness_runner_client_message", SessionRef, Ref, Local),
        // Without its rows a step would show other parts than the ones its readers have.
        ("harness_runner_step_picture", SessionRef, Ref, Keep),
        // Names that only the readers on this computer have seen.
        ("harness_runner_live_name", SessionRef, Ref, Local),
        (
            "harness_runner_sealed_move",
            NotMoved("harness moves with sealed parts at the source module"),
            Where("t.source=c.ref"),
            Local,
        ),
        (
            "harness_runner_sealed_package",
            NotMoved("packages in the source module's folder"),
            Where("t.cut_id IN (SELECT cut_id FROM {db}.harness_runner_sealed_move WHERE source=c.ref)"),
            Local,
        ),
        (
            "harness_runner_sealed_reply",
            NotMoved("the source module's answers to move calls"),
            Where("json_extract(t.request,'$.session_ref')=c.ref"),
            Local,
        ),
        (
            "harness_runner_restored_session",
            NotMoved("sessions restored on this computer"),
            Ref,
            Local,
        ),
        (
            "harness_runner_stopped_step",
            NotMoved("finalized facts for step events and payer rows owned by the source"),
            Ref,
            Local,
        ),
        // This Stop still names a live process in the source module's containment.
        // Moving its terminal run must not strand the outstanding native interrupt.
        (
            "harness_runner_deferred_interrupts",
            Refused("a pending native Stop must settle before the session can move"),
            Ref,
            Busy("stop_pending"),
        ),
        ("harness_runner_restore_calls", SessionRef, Ref, Local),
        ("harness_runner_payer_report", SessionRef, Ref, Local),
        ("harness_runner_payer_awaiting", SessionRef, Ref, Local),
        ("harness_runner_payer_pending_run", SessionRef, Ref, Local),
        ("harness_runner_output_ref_set", SessionRef, Ref, Keep),
        // Range reads can resolve these content-addressed snapshots only here, even
        // when their bytes were originally captured from a host's tool result.
        ("harness_runner_output_ref_content", SessionRef, Ref, OutputContent),
        ("harness_runner_output_ref_request", SessionRef, Ref, Local),
        ("harness_runner_output_ref_catalog", SessionRef, Ref, Local),
        ("harness_runner_output_ref_id", ByTrigger, Trigger, Derived),
        ("harness_runner_resealed_replies", SessionRef, Ref, Keep),
        // The session's agent stream: its cursor, and the record ids the stream holds. The
        // moved session goes on writing the same container's stream, which the row names.
        ("harness_runner_agent_stream", SessionRef, Ref, Local),
        ("harness_runner_agent_stream_id", SessionRef, Ref, Local),
        (
            "harness_runner_move_stream",
            NotMoved("Engram cannot rename the source session-ref container"),
            Ref,
            Local,
        ),
        (
            "harness_runner_move_stream_id",
            NotMoved("the record index belongs to the source session-ref container"),
            Ref,
            Local,
        ),
        (
            "harness_runner_journal_position",
            NotMoved("the position belongs to the source session-ref container"),
            Ref,
            Local,
        ),
        (
            "harness_runner_bring_back",
            Refused("the session's harness data are still being brought back from the backup"),
            Ref,
            Busy("session_restoring"),
        ),
        (
            "harness_runner_bring_back_owed",
            NotMoved("the source's own start after a restore"),
            Leave("startup schedules the restored chats separately"),
            Local,
        ),
        (
            "harness_runner_fetched",
            NotMoved("fetch provenance describes the computer that fetched the chat"),
            Ref,
            Local,
        ),
        (
            "harness_runner_stream_version",
            NotMoved("the noted version belongs to the source session-ref container"),
            Ref,
            Local,
        ),
        (
            "harness_runner_head_backup",
            NotMoved("the backup status describes this computer"),
            Ref,
            Local,
        ),
        // A discard authorizes deletion of streams under this module's binding on
        // this computer. That authorization must not travel with the session.
        (
            "harness_runner_stream_discard",
            NotMoved("stream discard belongs to the source's Engram binding"),
            Ref,
            Local,
        ),
        (
            "harness_runner_fragment_delete",
            NotMoved("fragment deletion belongs to the source's Engram binding"),
            Ref,
            Local,
        ),
        // Deleting a head's old backup containers is bookkeeping for this computer's
        // Engram binding; a moved session starts with none.
        (
            "harness_runner_legacy_discard",
            NotMoved("old-container deletion belongs to the source's Engram binding"),
            Where("t.head_ref=c.ref"),
            Local,
        ),
        ("runner_compaction_session", SessionRef, Ref, Keep),
        ("runner_compaction_progress", SessionRef, Ref, Keep),
        ("runner_history_floor", SessionRef, Ref, Keep),
        ("runner_part_number", SessionRef, Ref, Keep),
        ("runner_part_omission", SessionRef, Ref, Keep),
        ("runner_reply_view", SessionRef, Ref, Keep),
        // The highest statement stamp the session reserved, so the moved session's stamps
        // keep rising above the ones its provider already holds.
        ("runner_statement_seq", SessionRef, Ref, Keep),
        ("harness_event_body", EventBodies, Ref, Local),
        ("harness_fact_outbox", NotMoved("the source's event publisher outbox"), Numbered("seq", "CASE WHEN json_valid(t.body) THEN json_extract(t.body,'$.session_ref') END=c.ref OR t.event_id IN (SELECT event_key FROM {db}.harness_event_body WHERE session_ref=c.ref)"), Local),
        ("harness_fact_skipped", NotMoved("the source's event publisher gaps"), Leave("publisher gaps are counted across the store"), Local),
        ("harness_fact_metrics", NotMoved("the source's event publisher counters"), Leave("publisher counters describe the whole outbox"), Local),
        ("harness_runner_deleted_call", NotMoved("the source's late-result exclusions"), Leave("deleted calls no longer belong to a live chat"), Local),
        ("harness_runner_routing_outbox", NotMoved("the source's routing reports"), Numbered("seq", "json_extract(t.params,'$.session_ref')=c.ref OR json_extract(t.params,'$.run_id') IN (SELECT run_id FROM {db}.harness_runner_run WHERE session_ref=c.ref)"), Local),
        ("harness_runner_fork_ask", NotMoved("asks belong to the source's forks"), Where("t.fork_id IN (SELECT fork_id FROM {db}.harness_runner_fork WHERE session_ref=c.ref)"), Local),
        ("harness_delivery", HostSession { sequence: None }, Where("t.session IN (c.native,c.host,c.session)"), Local),
        ("harness_provider_target", HostSession { sequence: None }, Where("t.session IN (c.native,c.host,c.session)"), Local),
        (
            "harness_emulated_steer",
            HostSession {
                sequence: Some("sequence"),
            },
            Numbered("sequence", "t.session IN (c.native,c.host,c.session)"),
            Local,
        ),
        ("harness_adapter_checkpoint", HostSession { sequence: None }, Where("t.session IN (c.native,c.host,c.session)"), Local),
        (
            "cortexkit_schema_version",
            NotMoved("the store's own migration record"),
            Leave("the staged store records its own migrations"),
            Local,
        ),
        (
            "high_water_clock",
            NotMoved("the store's restore-check clocks, raised by the copy"),
            Leave("the staged store owns its allocation clocks"),
            Local,
        ),
        (
            "high_water_marker",
            NotMoved("the store's own restore-check identity"),
            Leave("the backup keeps its own store identity"),
            Local,
        ),
        (
            "high_water_floor",
            NotMoved("the store's own restore-check floors"),
            Leave("the staged store owns its allocation floors"),
            Local,
        ),
        (
            "high_water_scrub",
            NotMoved("the store's own restore history"),
            Leave("the backup keeps its own restore history"),
            Local,
        ),
        (
            "harness_runner_display_rules",
            NotMoved("the display rules the store's pages were served under"),
            Leave("one record describes the staged store as a whole"),
            Local,
        ),
        (
            "harness_runner_retired_native",
            NotMoved("host sessions whose cleanup finished, by native id"),
            Where("t.native_id=c.native"),
            Local,
        ),
        (
            "harness_outbox",
            NotMoved("an older build's callback outbox, which nothing reads"),
            Numbered("sequence", "json_extract(t.receipt,'$.request.session') IN (c.native,c.host,c.session)"),
            Local,
        ),
        (
            "harness_callback_refusal",
            NotMoved("an older build's callback outbox, which nothing reads"),
            Callback,
            Local,
        ),
        (
            "harness_late_result",
            NotMoved("late results of calls the old runner sent, which it is the custodian of"),
            Where("EXISTS(SELECT 1 FROM {db}.harness_runner_yielded_call y WHERE y.session_ref=c.ref AND y.provider=t.provider AND y.provider_key=t.call_key)"),
            Local,
        ),
        (
            "harness_late_cursor",
            NotMoved("the old runner's own place in each provider's late-result feed"),
            Leave("provider feed cursors are not per chat"),
            Local,
        ),
        ("harness_agent_swap", NotMoved("the agent-data move switch"), Leave("the ledger owns this trigger switch"), Local),
        (
            "harness_runner_payer_outbox",
            NotMoved("payer rows already decided, written to the payer store by attempt"),
            Numbered("seq", "json_extract(t.row,'$.harness')=c.harness AND json_extract(t.row,'$.session') IN (c.native,c.host,c.session)"),
            Local,
        ),
        ("harness_agent_move", NotMoved("agent-data moves, by cut"), Where("t.cut IN (SELECT cut FROM {db}.harness_agent_fence WHERE session=c.native)"), Local),
        ("harness_agent_reply", NotMoved("agent-data moves, by cut"), Where("t.cut IN (SELECT cut FROM {db}.harness_agent_fence WHERE session=c.native)"), Local),
        (
            "harness_agent_payload",
            NotMoved("agent-data moves, by cut"),
            Where("t.cut IN (SELECT cut FROM {db}.harness_agent_fence WHERE session=c.native)"),
            Local,
        ),
        ("harness_agent_probe", NotMoved("agent-data moves, by cut"), Where("t.cut IN (SELECT cut FROM {db}.harness_agent_fence WHERE session=c.native)"), Local),
        (
            "harness_runner_media_backfill",
            Refused("an OpenCode 2 media repair, which only OpenCode 2 sessions have"),
            Ref,
            Busy("media_repair_pending"),
        ),
        (
            "harness_runner_media_backfill_candidate",
            Refused("an OpenCode 2 media repair, which only OpenCode 2 sessions have"),
            Ref,
            Busy("media_repair_pending"),
        ),
        (
            "harness_runner_media_backfill_staged",
            Refused("an OpenCode 2 media repair, which only OpenCode 2 sessions have"),
            Ref,
            Busy("media_repair_pending"),
        ),
        (
            "harness_runner_media_backfill_totals",
            NotMoved("the OpenCode 2 media repair's totals over every session"),
            Leave("repair totals describe the whole store"),
            Local,
        ),
        (
            "high_water_affected",
            Refused("a restore repair the old runner hasn't finished for the session"),
            Where("t.subject=c.ref"),
            Busy("restore_repair_pending"),
        ),
        (
            "harness_agent_session",
            Refused("an OpenCode agent-data record, which only OpenCode sessions have"),
            Where("t.session=c.native"),
            Busy("legacy_session"),
        ),
        (
            "harness_agent_fence",
            Refused("an agent-data move under way for the session"),
            Where("t.session=c.native"),
            Local,
        ),
        (
            "harness_shim_message",
            Refused("an older build's message journal, which only OpenCode 1 sessions have"),
            Where("t.session=c.native"),
            Busy("legacy_session"),
        ),
        (
            "harness_shim_cursor",
            Refused("an older build's message journal, which only OpenCode 1 sessions have"),
            Where("t.session=c.native"),
            Busy("legacy_session"),
        ),
        (
            "harness_runner_fork",
            Refused("a fork of the session, which only OpenCode 2 sessions serve"),
            Ref,
            Local,
        ),
        (
            "harness_runner_fork_callers",
            Refused("a fork of the session, which only OpenCode 2 sessions serve"),
            Ref,
            Local,
        ),
        (
            "harness_runner_scenario_copy",
            Refused(
                "a scenario copy whose billing boundary belongs to this shared OpenCode 2 server",
            ),
            Ref,
            Busy("scenario_copy"),
        ),
    ]
};

pub fn treatment(table: &str) -> Option<Treatment> {
    TABLES
        .iter()
        .find(|(name, _, _, _)| *name == table)
        .map(|(_, treatment, _, _)| *treatment)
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
