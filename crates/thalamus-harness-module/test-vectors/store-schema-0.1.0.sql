-- Written by a_store_from_the_schema_baseline_starts_into_the_fresh_schema.
-- Regenerate only to move the baseline on deliberately; never edit it.
CREATE TABLE cortexkit_schema_version (namespace TEXT NOT NULL, version INTEGER NOT NULL, applied_at_unix INTEGER NOT NULL, PRIMARY KEY (namespace, version));
CREATE TABLE high_water_clock (
            family  TEXT PRIMARY KEY,
            value   INTEGER NOT NULL
        );
CREATE TABLE high_water_marker (
            id             INTEGER PRIMARY KEY CHECK (id = 0),
            store_uuid     TEXT NOT NULL,
            created_at_ms  INTEGER NOT NULL,
            generation     INTEGER NOT NULL
        );
CREATE TABLE high_water_floor (
            family  TEXT PRIMARY KEY,
            floor   INTEGER NOT NULL
        );
CREATE TABLE high_water_scrub (
            generation  INTEGER PRIMARY KEY,
            at_ms       INTEGER NOT NULL,
            reason      TEXT NOT NULL,
            detail      TEXT NOT NULL
        );
CREATE TABLE high_water_affected (
            owner       TEXT NOT NULL,
            subject     TEXT NOT NULL,
            generation  INTEGER NOT NULL,
            PRIMARY KEY (owner, subject)
        );
CREATE TABLE harness_delivery (
    id TEXT PRIMARY KEY NOT NULL,
    session TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('accepted', 'handed_to_host', 'landed', 'not_sent', 'outcome_unknown')),
    receipt TEXT NOT NULL CHECK (json_extract(receipt, '$.state.state') = state),
    caller_namespace TEXT NOT NULL,
    caller_id TEXT NOT NULL,
    UNIQUE (caller_namespace, caller_id)
);
CREATE TABLE harness_outbox (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    recipient TEXT NOT NULL,
    receipt TEXT NOT NULL,
    resolution INTEGER NOT NULL CHECK (resolution IN (0, 1)),
    acknowledged INTEGER NOT NULL DEFAULT 0 CHECK (acknowledged IN (0, 1))
);
CREATE TABLE harness_provider_target (
    provider TEXT NOT NULL,
    session TEXT NOT NULL,
    scope TEXT NOT NULL,
    PRIMARY KEY (provider, session, scope)
);
CREATE TABLE harness_emulated_steer (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    delivery_id TEXT NOT NULL UNIQUE REFERENCES harness_delivery(id),
    session TEXT NOT NULL,
    host_sequence INTEGER NOT NULL,
    record TEXT NOT NULL
);
CREATE TABLE harness_callback_refusal (sequence INTEGER PRIMARY KEY REFERENCES harness_outbox(sequence), code TEXT NOT NULL, refused_at INTEGER NOT NULL);
CREATE TABLE harness_adapter_checkpoint (adapter TEXT NOT NULL, session TEXT NOT NULL, checkpoint TEXT NOT NULL, PRIMARY KEY(adapter, session));
CREATE TRIGGER harness_forward_only BEFORE UPDATE OF state ON harness_delivery
WHEN NOT (
    (OLD.state = 'accepted' AND NEW.state IN ('handed_to_host', 'not_sent')) OR
    (OLD.state = 'handed_to_host' AND NEW.state IN ('landed', 'not_sent', 'outcome_unknown')) OR
    (OLD.state = 'outcome_unknown' AND NEW.state = 'landed' AND json_extract(NEW.receipt, '$.state.evidence.evidence') = 'host_history') OR
    (OLD.state = 'outcome_unknown' AND NEW.state = 'not_sent' AND json_extract(NEW.receipt, '$.state.reason.reason') = 'host_exited_before_landing')
)
BEGIN SELECT RAISE(ABORT, 'harness_invalid_transition'); END;
CREATE TABLE harness_agent_session (
    session TEXT PRIMARY KEY NOT NULL,
    record TEXT NOT NULL,
    native_path TEXT,
    baseline BLOB
);
CREATE TABLE harness_agent_move (
    cut TEXT PRIMARY KEY NOT NULL,
    step TEXT NOT NULL,
    refs TEXT
);
CREATE TABLE harness_agent_reply (
    cut TEXT NOT NULL,
    op TEXT NOT NULL,
    request TEXT NOT NULL,
    reply TEXT NOT NULL,
    PRIMARY KEY (cut, op)
);
CREATE TABLE harness_agent_payload (
    cut TEXT NOT NULL,
    ref_kind TEXT NOT NULL,
    ref TEXT NOT NULL,
    payload BLOB NOT NULL,
    PRIMARY KEY (cut, ref_kind, ref)
);
CREATE TABLE harness_agent_probe (
    cut TEXT NOT NULL,
    ref_kind TEXT NOT NULL,
    ref TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    PRIMARY KEY (cut, ref_kind, ref)
);
CREATE TABLE harness_agent_fence (
    session TEXT PRIMARY KEY NOT NULL,
    cut TEXT NOT NULL,
    holder TEXT
);
CREATE TABLE harness_agent_swap (active INTEGER NOT NULL CHECK (active IN (0, 1)));
CREATE TRIGGER harness_agent_delivery_insert BEFORE INSERT ON harness_delivery
WHEN (SELECT active FROM harness_agent_swap) = 0 AND EXISTS (SELECT 1 FROM harness_agent_fence WHERE session = NEW.session)
BEGIN SELECT RAISE(ABORT, 'harness_session_moving'); END;
CREATE TRIGGER harness_agent_delivery_update BEFORE UPDATE ON harness_delivery
WHEN (SELECT active FROM harness_agent_swap) = 0 AND EXISTS (SELECT 1 FROM harness_agent_fence WHERE session IN (OLD.session, NEW.session))
BEGIN SELECT RAISE(ABORT, 'harness_session_moving'); END;
CREATE TRIGGER harness_agent_delivery_delete BEFORE DELETE ON harness_delivery
WHEN (SELECT active FROM harness_agent_swap) = 0 AND EXISTS (SELECT 1 FROM harness_agent_fence WHERE session = OLD.session)
BEGIN SELECT RAISE(ABORT, 'harness_session_moving'); END;
CREATE TRIGGER harness_agent_steer_insert BEFORE INSERT ON harness_emulated_steer
WHEN (SELECT active FROM harness_agent_swap) = 0 AND EXISTS (SELECT 1 FROM harness_agent_fence WHERE session = NEW.session)
BEGIN SELECT RAISE(ABORT, 'harness_session_moving'); END;
CREATE TRIGGER harness_agent_steer_update BEFORE UPDATE ON harness_emulated_steer
WHEN (SELECT active FROM harness_agent_swap) = 0 AND EXISTS (SELECT 1 FROM harness_agent_fence WHERE session = OLD.session)
BEGIN SELECT RAISE(ABORT, 'harness_session_moving'); END;
CREATE TRIGGER harness_agent_steer_delete BEFORE DELETE ON harness_emulated_steer
WHEN (SELECT active FROM harness_agent_swap) = 0 AND EXISTS (SELECT 1 FROM harness_agent_fence WHERE session = OLD.session)
BEGIN SELECT RAISE(ABORT, 'harness_session_moving'); END;
CREATE INDEX harness_delivery_message ON harness_delivery(json_extract(receipt,'$.host_metadata.message_id'));
CREATE INDEX harness_delivery_handed ON harness_delivery(state) WHERE state = 'handed_to_host';
CREATE INDEX harness_delivery_landed_text ON harness_delivery(id) WHERE state = 'landed' AND json_extract(receipt,'$.request.text_sha256') IS NULL AND json_type(receipt,'$.request.text') = 'text' AND receipt -> '$.request.text' <> '""';
CREATE TABLE harness_late_result (provider TEXT NOT NULL, event_id TEXT NOT NULL, call_key TEXT NOT NULL, entry TEXT NOT NULL, stored_at INTEGER NOT NULL, PRIMARY KEY(provider, event_id));
CREATE INDEX harness_late_result_call ON harness_late_result(provider, call_key);
CREATE TABLE harness_late_cursor (provider TEXT PRIMARY KEY, cursor TEXT NOT NULL);
CREATE TABLE harness_runner_session (session_ref TEXT PRIMARY KEY NOT NULL, record TEXT NOT NULL, updated_at INTEGER NOT NULL);
CREATE TABLE harness_runner_send (session_ref TEXT NOT NULL, send_id TEXT NOT NULL, seq INTEGER NOT NULL, record TEXT NOT NULL, PRIMARY KEY(session_ref, send_id));
CREATE TABLE harness_runner_run (session_ref TEXT NOT NULL, run_id TEXT NOT NULL, seq INTEGER NOT NULL, record TEXT NOT NULL, summary TEXT, PRIMARY KEY(session_ref, run_id));
CREATE TABLE harness_runner_adopt (session_ref TEXT NOT NULL, send_id TEXT NOT NULL, record TEXT NOT NULL, PRIMARY KEY(session_ref, send_id));
CREATE TABLE harness_runner_event (session_ref TEXT NOT NULL, wal_seq INTEGER NOT NULL, sub_index INTEGER NOT NULL, event TEXT NOT NULL, PRIMARY KEY(session_ref, wal_seq, sub_index));
CREATE TABLE harness_runner_tombstone (session_ref TEXT NOT NULL, lineage TEXT NOT NULL, expired_at INTEGER NOT NULL, deleted INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(session_ref, lineage));
CREATE TABLE harness_runner_system (session_ref TEXT PRIMARY KEY NOT NULL, lineage TEXT NOT NULL, model TEXT NOT NULL, host TEXT NOT NULL);
CREATE TABLE harness_runner_lineage (
    session_ref TEXT NOT NULL, lineage TEXT NOT NULL,
    entry_count INTEGER NOT NULL DEFAULT 0 CHECK (entry_count >= 0),
    host_count INTEGER NOT NULL DEFAULT 0 CHECK (host_count >= 0 AND host_count <= entry_count),
    last_mid TEXT, last_assistant_ordinal INTEGER, latest_attributed_run TEXT,
    source_epoch TEXT, source_revision TEXT, source_cursor TEXT,
    tagged_through INTEGER, projection_through INTEGER,
    PRIMARY KEY (session_ref, lineage)
) WITHOUT ROWID;
CREATE TABLE harness_runner_run_summary (
    session_ref TEXT NOT NULL, lineage TEXT NOT NULL, run_id TEXT NOT NULL,
    state TEXT NOT NULL, start_ordinal INTEGER, last_entry_ordinal INTEGER,
    final_assistant_ordinal INTEGER, final_finish TEXT,
    completed_steps INTEGER NOT NULL DEFAULT 0 CHECK (completed_steps >= 0),
    usage TEXT NOT NULL, projection_through INTEGER,
    PRIMARY KEY (session_ref, lineage, run_id)
) WITHOUT ROWID;
CREATE TABLE harness_runner_crash_edit (
    session_ref TEXT NOT NULL, native_mid TEXT NOT NULL,
    part_key TEXT NOT NULL CHECK (length(part_key) > 0),
    transition_id TEXT NOT NULL, content_digest TEXT, native_position INTEGER,
    PRIMARY KEY (session_ref, native_mid, part_key)
) WITHOUT ROWID;
CREATE INDEX harness_runner_crash_edit_transition ON harness_runner_crash_edit(session_ref, transition_id);
CREATE TABLE harness_runner_entry_part (
    session_ref TEXT NOT NULL, lineage TEXT NOT NULL, mid TEXT NOT NULL,
    wire_part INTEGER NOT NULL, native_id TEXT NOT NULL, native_position INTEGER NOT NULL,
    content_digest TEXT NOT NULL,
    PRIMARY KEY(session_ref,lineage,mid,native_id),
    UNIQUE(session_ref,lineage,mid,wire_part)
) WITHOUT ROWID;
CREATE TABLE harness_runner_transition (
    session_ref TEXT NOT NULL, old_lineage TEXT NOT NULL, new_lineage TEXT NOT NULL,
    prefix_count INTEGER NOT NULL, completed INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY(session_ref,new_lineage)
) WITHOUT ROWID;
CREATE TABLE harness_runner_landing_intent (
    session_ref TEXT NOT NULL, send_id TEXT NOT NULL, record TEXT NOT NULL,
    PRIMARY KEY(session_ref,send_id)
) WITHOUT ROWID;
CREATE TABLE harness_runner_entry_fact (
    session_ref TEXT NOT NULL, lineage TEXT NOT NULL,
    ordinal INTEGER NOT NULL CHECK (ordinal >= 0),
    mid TEXT NOT NULL, parts TEXT NOT NULL,
    chars_through INTEGER NOT NULL CHECK (chars_through >= 0),
    model_user INTEGER, marker_user INTEGER, path_entry INTEGER,
    reading INTEGER, overflow INTEGER, turn_user INTEGER,
    facts TEXT NOT NULL,
    PRIMARY KEY (session_ref, lineage, ordinal)
) WITHOUT ROWID;
CREATE INDEX harness_runner_entry_fact_mid ON harness_runner_entry_fact(session_ref, lineage, mid);
CREATE TABLE "harness_runner_entry" (
    session_ref TEXT NOT NULL, lineage TEXT NOT NULL,
    ordinal INTEGER NOT NULL CHECK (ordinal >= 0),
    mid TEXT NOT NULL CHECK (length(mid) > 0), written_at INTEGER NOT NULL,
    role TEXT NOT NULL, parent_mid TEXT,
    origin TEXT NOT NULL CHECK (origin IN ('host', 'runner')),
    host_semantic_digest TEXT NOT NULL, entry_digest TEXT NOT NULL,
    run_id TEXT, delivered_as TEXT, anchor_mid TEXT,
    tag_rendered INTEGER NOT NULL CHECK (tag_rendered IN (0, 1)),
    raw_bytes INTEGER NOT NULL CHECK (raw_bytes > 0),
    raw TEXT CHECK (raw IS NULL OR length(CAST(raw AS BLOB)) = raw_bytes),
    PRIMARY KEY (session_ref, lineage, ordinal)
) WITHOUT ROWID;
CREATE UNIQUE INDEX harness_runner_entry_mid ON harness_runner_entry(session_ref, lineage, mid);
CREATE INDEX harness_runner_entry_role ON harness_runner_entry(session_ref, lineage, role, ordinal);
CREATE INDEX harness_runner_entry_run ON harness_runner_entry(session_ref, lineage, run_id, ordinal);
CREATE INDEX harness_runner_entry_anchor ON harness_runner_entry(session_ref, lineage, anchor_mid, ordinal);
CREATE INDEX harness_runner_entry_held ON harness_runner_entry(session_ref, lineage, ordinal) WHERE raw IS NOT NULL;
CREATE TABLE harness_runner_entry_media (
    session_ref TEXT NOT NULL, lineage TEXT NOT NULL,
    ordinal INTEGER NOT NULL CHECK (ordinal >= 0),
    digest TEXT NOT NULL, parts TEXT NOT NULL, payloads TEXT NOT NULL,
    PRIMARY KEY (session_ref, lineage, ordinal)
) WITHOUT ROWID;
CREATE TABLE harness_runner_content_source (
    session_ref TEXT PRIMARY KEY NOT NULL,
    harness TEXT NOT NULL,
    locator TEXT NOT NULL
) WITHOUT ROWID;
CREATE TABLE harness_runner_window (
    session_ref TEXT NOT NULL, lineage TEXT NOT NULL,
    first_ordinal INTEGER NOT NULL DEFAULT 0 CHECK (first_ordinal >= 0),
    seed_required INTEGER NOT NULL DEFAULT 0 CHECK (seed_required IN (0, 1)),
    cut TEXT, row_count INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (session_ref, lineage)
) WITHOUT ROWID;
CREATE TABLE harness_runner_message_index (
    session_ref TEXT NOT NULL, mid TEXT NOT NULL,
    ordinal INTEGER NOT NULL CHECK (ordinal >= 0), written_at INTEGER NOT NULL,
    PRIMARY KEY (session_ref, mid)
) WITHOUT ROWID;
CREATE INDEX harness_runner_message_ordinal ON harness_runner_message_index(session_ref, ordinal);
CREATE TABLE harness_runner_window_tag (
    session_ref TEXT NOT NULL, lineage TEXT NOT NULL, mid TEXT NOT NULL,
    part_id TEXT NOT NULL, n INTEGER NOT NULL CHECK (n >= 0),
    PRIMARY KEY (session_ref, lineage, mid, part_id)
) WITHOUT ROWID;
CREATE TABLE harness_runner_window_transport (
    session_ref TEXT PRIMARY KEY,
    seq INTEGER NOT NULL,
    record TEXT NOT NULL
);
CREATE TABLE harness_runner_window_view (
    session_ref TEXT PRIMARY KEY, lineage TEXT NOT NULL,
    seq INTEGER NOT NULL, record TEXT NOT NULL
);
CREATE INDEX harness_runner_live_send ON harness_runner_send(session_ref, json_extract(record,'$.lineage'), seq)
WHERE json_extract(record, '$.state') = 'accepted'
  AND (COALESCE(json_extract(record, '$.delivered.as'), 'pending') = 'pending'
       OR json_extract(record, '$.reconcile_deadline_ms') IS NOT NULL);
CREATE INDEX harness_runner_live_run ON harness_runner_run(session_ref, json_extract(summary,'$.lineage'), seq)
WHERE json_extract(summary, '$.state') IN ('active', 'pending');
CREATE INDEX harness_runner_send_order ON harness_runner_send(session_ref, seq);
CREATE INDEX harness_runner_run_order ON harness_runner_run(session_ref, seq);
CREATE INDEX harness_runner_entry_origin_order ON harness_runner_entry(session_ref, lineage, origin, ordinal);
CREATE INDEX harness_runner_unowned_mid ON harness_runner_entry(session_ref, lineage, mid) WHERE run_id IS NULL;
CREATE INDEX harness_runner_unowned_parent ON harness_runner_entry(session_ref, lineage, parent_mid) WHERE run_id IS NULL;
CREATE INDEX harness_runner_landing_mid ON harness_runner_send(session_ref, json_extract(record,'$.ordered.tool_result.mid'))
WHERE json_extract(record,'$.ordered.tool_result') IS NOT NULL;
CREATE INDEX harness_runner_send_proof ON harness_runner_send(session_ref, json_extract(record,'$.ordered.proof_id'))
WHERE json_extract(record,'$.ordered.proof_id') IS NOT NULL;
CREATE TABLE harness_runner_mid_owner (
    session_ref TEXT NOT NULL, mid TEXT NOT NULL,
    run_id TEXT NOT NULL, delivered_as TEXT,
    PRIMARY KEY(session_ref, mid)
) WITHOUT ROWID;
CREATE TABLE harness_runner_call (
    session_ref TEXT NOT NULL, run_id TEXT NOT NULL, slot INTEGER NOT NULL,
    native_mid TEXT NOT NULL, position INTEGER NOT NULL,
    tool_call_id TEXT NOT NULL, outcome TEXT NOT NULL, record TEXT NOT NULL,
    PRIMARY KEY(session_ref, run_id, slot),
    UNIQUE(session_ref, run_id, native_mid, position)
) WITHOUT ROWID;
CREATE INDEX harness_runner_call_identity ON harness_runner_call(session_ref, run_id, tool_call_id, position);
CREATE INDEX harness_runner_call_live ON harness_runner_call(session_ref, run_id)
WHERE outcome IN ('pending','indeterminate');
CREATE TABLE harness_runner_native_pending (
    session_ref TEXT NOT NULL, mid TEXT NOT NULL,
    PRIMARY KEY(session_ref, mid)
) WITHOUT ROWID;
CREATE TABLE harness_runner_live_call (
    session_ref TEXT NOT NULL, run_id TEXT NOT NULL,
    native_mid TEXT NOT NULL, position INTEGER NOT NULL,
    tool_call_id TEXT NOT NULL, record TEXT NOT NULL,
    PRIMARY KEY(session_ref, native_mid, position)
) WITHOUT ROWID;
CREATE TABLE harness_runner_run_steer (
    session_ref TEXT NOT NULL, run_id TEXT NOT NULL, seq INTEGER NOT NULL, send_id TEXT NOT NULL,
    PRIMARY KEY(session_ref, run_id, send_id)
) WITHOUT ROWID;
CREATE INDEX harness_runner_run_steer_order ON harness_runner_run_steer(session_ref, run_id, seq);
CREATE TABLE harness_runner_call_cursor (
    session_ref TEXT NOT NULL, run_id TEXT NOT NULL, cursor TEXT NOT NULL, offset INTEGER NOT NULL,
    PRIMARY KEY(session_ref, run_id, cursor)
) WITHOUT ROWID;
CREATE TABLE harness_runner_resync (session_ref TEXT PRIMARY KEY, record TEXT NOT NULL);
CREATE TABLE harness_runner_retired_source (session_ref TEXT NOT NULL, mid TEXT NOT NULL, PRIMARY KEY(session_ref,mid)) WITHOUT ROWID;
CREATE INDEX harness_runner_cut_marker ON harness_runner_window(session_ref,json_extract(cut,'$.mid'));
CREATE INDEX harness_runner_send_delivery ON harness_runner_send(session_ref,json_extract(record,'$.delivery_id'));
CREATE TABLE harness_event_body (
 event_key TEXT PRIMARY KEY, event_name TEXT NOT NULL, body TEXT NOT NULL,
 digest TEXT NOT NULL, session_ref TEXT NOT NULL, agent TEXT, scope TEXT,
 retained_at INTEGER NOT NULL, published_at INTEGER);
CREATE INDEX harness_event_age ON harness_event_body(retained_at);
CREATE TABLE harness_fact_outbox (
        seq INTEGER PRIMARY KEY AUTOINCREMENT,
        event_name TEXT NOT NULL, event_id TEXT NOT NULL, body TEXT NOT NULL,
        published INTEGER NOT NULL DEFAULT 0,
        published_at_ms INTEGER,
        UNIQUE(event_name,event_id));
CREATE INDEX harness_fact_pending ON harness_fact_outbox(event_name,seq) WHERE published=0;
CREATE INDEX harness_fact_published ON harness_fact_outbox(event_name,published_at_ms) WHERE published=1;
CREATE TABLE harness_fact_skipped (
        event_name TEXT NOT NULL, reason TEXT NOT NULL, count INTEGER NOT NULL,
        PRIMARY KEY(event_name,reason));
CREATE TABLE harness_fact_metrics (
        event_name TEXT PRIMARY KEY, pending INTEGER NOT NULL DEFAULT 0,
        dropped INTEGER NOT NULL DEFAULT 0, warned_dropped INTEGER NOT NULL DEFAULT 0,
        last_warn_ms INTEGER);
CREATE TABLE harness_send_notice_position (
        session_ref TEXT NOT NULL, send_id TEXT NOT NULL,
        projection TEXT NOT NULL,
        PRIMARY KEY(session_ref,send_id));
CREATE TABLE harness_send_notice_sequence (
        session_ref TEXT PRIMARY KEY, seq INTEGER NOT NULL);
CREATE INDEX harness_send_notice_run ON harness_runner_send(session_ref,json_extract(record,'$.run_id'));
CREATE INDEX harness_send_notice_delivery ON harness_runner_send(json_extract(record,'$.delivery_id'));
CREATE TABLE harness_runner_tool_change (
        session_ref TEXT NOT NULL,
        call_key TEXT NOT NULL,
        wal_seq INTEGER NOT NULL,
        sub_index INTEGER NOT NULL,
        event TEXT NOT NULL,
        PRIMARY KEY(session_ref,call_key),
        UNIQUE(session_ref,wal_seq,sub_index)
    ) WITHOUT ROWID;
CREATE VIEW harness_runner_subscribe_event AS
        SELECT session_ref,wal_seq,sub_index,event FROM harness_runner_event
        UNION ALL
        SELECT session_ref,wal_seq,sub_index,event FROM harness_runner_tool_change;
CREATE TABLE harness_runner_tool_catalog (
    session_ref TEXT NOT NULL,
    provider TEXT NOT NULL,
    generation INTEGER NOT NULL,
    request TEXT NOT NULL,
    digest TEXT NOT NULL,
    PRIMARY KEY(session_ref,generation,provider)
) WITHOUT ROWID;
CREATE TABLE harness_runner_tool_catalog_install (
    session_ref TEXT PRIMARY KEY,
    candidate TEXT NOT NULL
) WITHOUT ROWID;
CREATE TABLE harness_runner_tool_catalog_ready (
    session_ref TEXT PRIMARY KEY,
    evaluation TEXT NOT NULL
) WITHOUT ROWID;
CREATE TABLE harness_runner_tool_catalog_probe (
    session_ref TEXT NOT NULL,
    provider TEXT NOT NULL,
    attempted_at_ms INTEGER NOT NULL,
    PRIMARY KEY(session_ref,provider)
) WITHOUT ROWID;
CREATE INDEX harness_runner_event_lineage ON harness_runner_event(session_ref, json_extract(event,'$.lineage_id'), wal_seq, sub_index) WHERE json_valid(event) AND json_extract(event,'$.lineage_id') IS NOT NULL;
CREATE TABLE harness_runner_history_rewrite (session_ref TEXT NOT NULL, history_version INTEGER NOT NULL, changed_from INTEGER, PRIMARY KEY(session_ref, history_version)) WITHOUT ROWID;
CREATE TABLE runner_retention (session TEXT PRIMARY KEY, generation INTEGER NOT NULL, retired INTEGER NOT NULL);
CREATE TABLE harness_runner_cleanup (session_ref TEXT NOT NULL, lineage TEXT NOT NULL, compaction INTEGER NOT NULL, shim INTEGER NOT NULL, host INTEGER NOT NULL, PRIMARY KEY(session_ref,lineage));
CREATE TABLE harness_runner_retired_native (native_id TEXT PRIMARY KEY NOT NULL);
CREATE TABLE harness_shim_message (
    session TEXT NOT NULL,
    seq INTEGER NOT NULL,
    mid TEXT NOT NULL,
    digest TEXT NOT NULL,
    body TEXT NOT NULL,
    PRIMARY KEY (session, seq),
    UNIQUE (session, mid)
);
CREATE TABLE harness_shim_cursor (
    session TEXT PRIMARY KEY,
    last_seq INTEGER NOT NULL,
    last_mid TEXT NOT NULL,
    last_digest TEXT NOT NULL
);
CREATE TABLE harness_runner_user_command (
        session_ref TEXT NOT NULL, invocation_id TEXT NOT NULL,
        call_key TEXT NOT NULL, record TEXT NOT NULL, terminal_ms INTEGER,
        PRIMARY KEY(session_ref,invocation_id), UNIQUE(session_ref,call_key));
CREATE INDEX harness_runner_command_terminal
        ON harness_runner_user_command(session_ref,terminal_ms) WHERE terminal_ms IS NOT NULL;
CREATE INDEX harness_runner_command_due
        ON harness_runner_user_command(session_ref,json_extract(record,'$.next_pull_ms'))
        WHERE invocation_id<>'' AND terminal_ms IS NULL;
CREATE TABLE harness_runner_media (session_ref TEXT NOT NULL, lineage TEXT NOT NULL, sha256 TEXT NOT NULL, mid TEXT NOT NULL, path TEXT NOT NULL, mime TEXT NOT NULL, size INTEGER NOT NULL, PRIMARY KEY(session_ref,lineage,sha256,mid,path)) WITHOUT ROWID;
CREATE TABLE harness_runner_upload (session_ref TEXT NOT NULL, upload_id TEXT NOT NULL, mime TEXT NOT NULL, size INTEGER NOT NULL, sha256 TEXT NOT NULL, committed_at INTEGER, received INTEGER NOT NULL DEFAULT 0, digest_state TEXT, gone INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(session_ref,upload_id));
CREATE TABLE harness_runner_upload_chunk (session_ref TEXT NOT NULL, upload_id TEXT NOT NULL, offset INTEGER NOT NULL, data BLOB NOT NULL, PRIMARY KEY(session_ref,upload_id,offset));
CREATE TABLE harness_runner_upload_send (session_ref TEXT NOT NULL, delivery_id TEXT NOT NULL, uploads TEXT NOT NULL, PRIMARY KEY(session_ref,delivery_id));
CREATE UNIQUE INDEX harness_runner_upload_delivery ON harness_runner_upload_send(delivery_id);
CREATE TABLE harness_runner_upload_digest (session_ref TEXT NOT NULL, sha256 TEXT NOT NULL, upload_id TEXT NOT NULL, delivery_id TEXT NOT NULL, PRIMARY KEY(session_ref,sha256,upload_id,delivery_id));
CREATE TABLE harness_runner_usage_step (session_ref TEXT NOT NULL, mid TEXT NOT NULL, PRIMARY KEY(session_ref,mid)) WITHOUT ROWID;
CREATE TABLE harness_runner_session_usage (session_ref TEXT PRIMARY KEY, usage TEXT NOT NULL);
CREATE TABLE harness_runner_model_digest (session_ref TEXT NOT NULL, mid TEXT NOT NULL, digest TEXT NOT NULL, PRIMARY KEY(session_ref,mid)) WITHOUT ROWID;
CREATE TABLE harness_runner_call_dispatch (session_ref TEXT NOT NULL, call_key TEXT NOT NULL CHECK(length(call_key)>0), module_id TEXT NOT NULL, schema_pin TEXT NOT NULL CHECK(length(schema_pin)>0), PRIMARY KEY(session_ref,call_key)) WITHOUT ROWID;
CREATE TABLE harness_runner_call_times (session_ref TEXT NOT NULL, call_key TEXT NOT NULL CHECK(length(call_key)>0), dispatched_at INTEGER, answered_at INTEGER, PRIMARY KEY(session_ref,call_key)) WITHOUT ROWID;
CREATE TABLE harness_runner_output_ref_set (
        session_ref TEXT NOT NULL, set_id TEXT NOT NULL, mid TEXT NOT NULL,
        call_key TEXT NOT NULL, descriptor TEXT NOT NULL, records TEXT NOT NULL,
        PRIMARY KEY(session_ref,set_id), UNIQUE(session_ref,mid,call_key)) WITHOUT ROWID;
CREATE TABLE harness_runner_output_ref_content (
        session_ref TEXT NOT NULL, sha256 TEXT NOT NULL, content BLOB NOT NULL,
        PRIMARY KEY(session_ref,sha256)) WITHOUT ROWID;
CREATE TABLE harness_runner_output_ref_request (
        session_ref TEXT NOT NULL, mid TEXT NOT NULL, request TEXT NOT NULL,
        PRIMARY KEY(session_ref,mid)) WITHOUT ROWID;
CREATE TABLE harness_runner_output_ref_catalog (
        session_ref TEXT NOT NULL, plan_id TEXT NOT NULL, catalog TEXT NOT NULL,
        PRIMARY KEY(session_ref,plan_id)) WITHOUT ROWID;
CREATE TABLE harness_runner_output_ref_id (
        session_ref TEXT NOT NULL, ref_id TEXT NOT NULL, set_id TEXT NOT NULL,
        position INTEGER NOT NULL,
        PRIMARY KEY(session_ref,ref_id,set_id)) WITHOUT ROWID;
CREATE INDEX harness_runner_output_ref_id_set
        ON harness_runner_output_ref_id(session_ref,set_id);
CREATE TRIGGER harness_runner_output_ref_id_insert
    AFTER INSERT ON harness_runner_output_ref_set BEGIN
        INSERT OR IGNORE INTO harness_runner_output_ref_id
            SELECT NEW.session_ref, json_extract(value,'$.ref_id'), NEW.set_id, key
            FROM json_each(NEW.records) WHERE json_type(value,'$.ref_id')='text';
    END;
CREATE TRIGGER harness_runner_output_ref_id_update
    AFTER UPDATE ON harness_runner_output_ref_set BEGIN
        DELETE FROM harness_runner_output_ref_id
            WHERE session_ref=OLD.session_ref AND set_id=OLD.set_id;
        INSERT OR IGNORE INTO harness_runner_output_ref_id
            SELECT NEW.session_ref, json_extract(value,'$.ref_id'), NEW.set_id, key
            FROM json_each(NEW.records) WHERE json_type(value,'$.ref_id')='text';
    END;
CREATE TRIGGER harness_runner_output_ref_id_delete
    AFTER DELETE ON harness_runner_output_ref_set BEGIN
        DELETE FROM harness_runner_output_ref_id
            WHERE session_ref=OLD.session_ref AND set_id=OLD.set_id;
    END;
CREATE TABLE harness_runner_display_rules (applied INTEGER NOT NULL);
CREATE TABLE harness_runner_resealed_replies (session_ref TEXT PRIMARY KEY) WITHOUT ROWID;
CREATE TABLE harness_runner_media_backfill (session_ref TEXT PRIMARY KEY, scanned_through INTEGER, scanned INTEGER NOT NULL DEFAULT 0) WITHOUT ROWID;
CREATE TABLE harness_runner_media_backfill_candidate (session_ref TEXT NOT NULL, mid TEXT NOT NULL, PRIMARY KEY(session_ref,mid)) WITHOUT ROWID;
CREATE TABLE harness_runner_media_backfill_staged (session_ref TEXT NOT NULL, lineage TEXT NOT NULL, ordinal INTEGER NOT NULL, mid TEXT NOT NULL, entry_digest TEXT NOT NULL, digest TEXT NOT NULL, parts TEXT NOT NULL, payloads TEXT NOT NULL, media TEXT NOT NULL, PRIMARY KEY(session_ref,lineage,ordinal)) WITHOUT ROWID;
CREATE TABLE harness_runner_media_backfill_totals (finished INTEGER NOT NULL, sessions INTEGER NOT NULL, messages INTEGER NOT NULL, media INTEGER NOT NULL, unread INTEGER NOT NULL);
CREATE TABLE harness_runner_session_part (
    digest TEXT PRIMARY KEY CHECK (length(digest) = 64),
    json TEXT NOT NULL
) WITHOUT ROWID;
CREATE TABLE harness_runner_tool_call (session_ref TEXT NOT NULL, call_key TEXT NOT NULL CHECK(length(call_key)>0), tool_call_id TEXT NOT NULL, incarnation TEXT NOT NULL, provider TEXT NOT NULL, tool TEXT NOT NULL, schema_pin TEXT NOT NULL, args_digest TEXT NOT NULL, args TEXT, execution_mode TEXT, scope TEXT NOT NULL, deadline_at INTEGER NOT NULL, state TEXT NOT NULL CHECK(state IN ('dispatched','held','done','unknown','tombstone')), outcome TEXT, provider_key TEXT NOT NULL, dispatches INTEGER NOT NULL CHECK(dispatches>0), withdrawal TEXT, changed_at INTEGER NOT NULL, tool_route TEXT, PRIMARY KEY(session_ref,call_key)) WITHOUT ROWID;
CREATE INDEX harness_runner_tool_call_open ON harness_runner_tool_call(provider,provider_key) WHERE state IN ('dispatched','held');
CREATE INDEX harness_runner_tool_call_model ON harness_runner_tool_call(session_ref,tool_call_id);
CREATE TABLE harness_runner_yielded_call (session_ref TEXT NOT NULL, call_key TEXT NOT NULL CHECK(length(call_key)>0), provider TEXT NOT NULL, provider_key TEXT NOT NULL CHECK(length(provider_key)>0), carrier TEXT NOT NULL, tool TEXT NOT NULL, scope TEXT NOT NULL, yielded_at INTEGER NOT NULL, noticed_at INTEGER, PRIMARY KEY(session_ref,call_key)) WITHOUT ROWID;
CREATE INDEX harness_runner_yielded_call_waiting ON harness_runner_yielded_call(provider,provider_key) WHERE noticed_at IS NULL;
CREATE TABLE harness_runner_deleted_call (
            provider TEXT NOT NULL, call_key TEXT NOT NULL, deleted_at INTEGER NOT NULL,
            PRIMARY KEY(provider, call_key)) WITHOUT ROWID;
CREATE INDEX harness_runner_deleted_call_expiry ON harness_runner_deleted_call(deleted_at);
CREATE TRIGGER harness_late_result_skip_deleted BEFORE INSERT ON harness_late_result
        WHEN EXISTS(SELECT 1 FROM harness_runner_deleted_call
                    WHERE provider=NEW.provider AND call_key=NEW.call_key)
        BEGIN SELECT RAISE(IGNORE); END;
CREATE TABLE harness_runner_provider_notice_key (session_ref TEXT NOT NULL, provider TEXT NOT NULL, notice_key TEXT NOT NULL CHECK(length(notice_key)>0), PRIMARY KEY(session_ref,provider,notice_key)) WITHOUT ROWID;
CREATE TABLE harness_runner_stop_all (session_ref TEXT NOT NULL, request_id TEXT NOT NULL CHECK(length(request_id) BETWEEN 1 AND 128), reply TEXT NOT NULL, stored_at INTEGER NOT NULL, PRIMARY KEY(session_ref,request_id)) WITHOUT ROWID;
CREATE TABLE harness_runner_request_answers (session_ref TEXT NOT NULL, route TEXT NOT NULL, request_id TEXT NOT NULL CHECK(length(request_id) BETWEEN 1 AND 128), answer TEXT NOT NULL, restore_epoch TEXT, plan_identity TEXT, stored_at INTEGER NOT NULL, PRIMARY KEY(session_ref,route,request_id)) WITHOUT ROWID;
CREATE TABLE harness_runner_run_request_facts (session_ref TEXT PRIMARY KEY NOT NULL, run_id TEXT NOT NULL, first_request_seen INTEGER NOT NULL, final_step INTEGER NOT NULL, stored_at INTEGER NOT NULL);
CREATE TABLE harness_runner_report_acks (session_ref TEXT NOT NULL, key TEXT NOT NULL, restore_epoch TEXT, stored_at INTEGER NOT NULL, PRIMARY KEY(session_ref,key)) WITHOUT ROWID;
CREATE TABLE harness_runner_step_refusals (session_ref TEXT PRIMARY KEY, run_id TEXT NOT NULL, reason TEXT NOT NULL, stored_at INTEGER NOT NULL) WITHOUT ROWID;
CREATE TABLE harness_runner_deferred_interrupts (session_ref TEXT NOT NULL, run_id TEXT NOT NULL, intent TEXT NOT NULL, PRIMARY KEY(session_ref,run_id)) WITHOUT ROWID;
CREATE TABLE harness_runner_restore_calls (session_ref TEXT NOT NULL, message_id TEXT NOT NULL CHECK(length(message_id) BETWEEN 1 AND 512), stored_at INTEGER NOT NULL, PRIMARY KEY(session_ref,message_id)) WITHOUT ROWID;
CREATE TABLE harness_runner_fork (fork_id TEXT PRIMARY KEY, session_ref TEXT NOT NULL, child TEXT NOT NULL, record TEXT NOT NULL) WITHOUT ROWID;
CREATE INDEX harness_runner_fork_session ON harness_runner_fork(session_ref);
CREATE INDEX harness_runner_fork_child ON harness_runner_fork(child);
CREATE TABLE harness_runner_fork_ask (fork_id TEXT NOT NULL, ask_id TEXT NOT NULL, record TEXT NOT NULL, PRIMARY KEY(fork_id, ask_id)) WITHOUT ROWID;
CREATE TABLE harness_runner_fork_callers (session_ref TEXT PRIMARY KEY, callers TEXT NOT NULL) WITHOUT ROWID;
CREATE TABLE harness_runner_scenario_copy (native TEXT PRIMARY KEY, session_ref TEXT NOT NULL UNIQUE, imported_through_seq INTEGER NOT NULL CHECK(imported_through_seq >= 0), copied_at_ms INTEGER NOT NULL, caller_principal TEXT NOT NULL) WITHOUT ROWID;
CREATE TABLE harness_runner_payer_report (
        session_ref TEXT NOT NULL, attempt_id TEXT NOT NULL, arrival INTEGER NOT NULL,
        request_group INTEGER NOT NULL, harness TEXT NOT NULL, session TEXT NOT NULL,
        report TEXT NOT NULL, received_at_ms INTEGER NOT NULL,
        PRIMARY KEY(session_ref, attempt_id)) WITHOUT ROWID;
CREATE TABLE harness_runner_payer_awaiting (
        session_ref TEXT NOT NULL, response_id TEXT NOT NULL, step_ref TEXT NOT NULL,
        stored_at_ms INTEGER NOT NULL,
        PRIMARY KEY(session_ref, response_id)) WITHOUT ROWID;
CREATE TABLE harness_runner_payer_outbox (
        seq INTEGER PRIMARY KEY, attempt_id TEXT NOT NULL UNIQUE, row TEXT NOT NULL);
CREATE TABLE harness_runner_signed_floor (session_ref TEXT PRIMARY KEY, through_mid TEXT NOT NULL CHECK(length(through_mid)>0), through_ordinal INTEGER NOT NULL CHECK(through_ordinal>=0), tools_digest TEXT NOT NULL) WITHOUT ROWID;
CREATE TABLE harness_runner_offered_tools (session_ref TEXT PRIMARY KEY, tools TEXT NOT NULL) WITHOUT ROWID;
CREATE TABLE harness_runner_message_numbers (
    session_ref TEXT NOT NULL,
    ordinal INTEGER NOT NULL,
    mid TEXT NOT NULL,
    low INTEGER,
    high INTEGER,
    PRIMARY KEY(session_ref, ordinal)
) WITHOUT ROWID;
CREATE TABLE runner_compaction_session (
    session_ref TEXT PRIMARY KEY NOT NULL,
    views TEXT NOT NULL,
    outbox TEXT NOT NULL,
    setup TEXT NOT NULL
);
CREATE TABLE runner_part_omission (
    session_ref TEXT NOT NULL,
    mid TEXT NOT NULL,
    part TEXT NOT NULL,
    decision INTEGER NOT NULL CHECK(decision IN (0,1,2)),
    PRIMARY KEY(session_ref,mid,part)
) WITHOUT ROWID;
CREATE TABLE harness_runner_number_fill (
    session_ref TEXT PRIMARY KEY NOT NULL,
    lineage TEXT NOT NULL,
    state TEXT NOT NULL,
    start INTEGER,
    frontier INTEGER,
    checked INTEGER NOT NULL DEFAULT 0,
    forward INTEGER,
    forward_high INTEGER,
    found INTEGER,
    expected INTEGER
) WITHOUT ROWID;
CREATE TABLE harness_runner_number_unknown (
    session_ref TEXT NOT NULL,
    kind TEXT NOT NULL,
    first INTEGER NOT NULL,
    last INTEGER NOT NULL,
    first_mid TEXT NOT NULL,
    last_mid TEXT NOT NULL,
    low INTEGER NOT NULL,
    high INTEGER NOT NULL,
    through_mid TEXT,
    cause TEXT NOT NULL,
    PRIMARY KEY (session_ref, kind)
) WITHOUT ROWID;
CREATE TABLE harness_runner_routing_outbox (
        seq INTEGER PRIMARY KEY AUTOINCREMENT,
        event_id TEXT NOT NULL UNIQUE,
        module TEXT NOT NULL,
        kind TEXT NOT NULL,
        params TEXT NOT NULL,
        stored_at_ms INTEGER NOT NULL,
        parked TEXT
    );
CREATE TABLE harness_runner_agent_stream (
        session_ref TEXT PRIMARY KEY,
        container TEXT NOT NULL,
        harness TEXT NOT NULL,
        native_session TEXT NOT NULL,
        host_version TEXT NOT NULL,
        stream_end INTEGER NOT NULL,
        hash_state TEXT NOT NULL,
        position TEXT NOT NULL,
        unconfirmed TEXT NOT NULL,
        partial TEXT,
        retention TEXT,
        cloud_end INTEGER NOT NULL,
        covered INTEGER NOT NULL,
        updated_at_ms INTEGER NOT NULL
    ) WITHOUT ROWID;
CREATE TABLE harness_runner_agent_stream_id (
        session_ref TEXT NOT NULL,
        record_id TEXT NOT NULL,
        bytes INTEGER NOT NULL,
        digest TEXT NOT NULL,
        put_at INTEGER NOT NULL,
        removed_at INTEGER,
        PRIMARY KEY(session_ref, record_id)
    ) WITHOUT ROWID;
CREATE TABLE runner_history_floor (
    session_ref TEXT PRIMARY KEY NOT NULL,
    history_version INTEGER NOT NULL
);
CREATE TABLE runner_part_number (
    session_ref TEXT NOT NULL,
    number INTEGER NOT NULL,
    since_ms INTEGER NOT NULL,
    mid TEXT NOT NULL,
    part TEXT NOT NULL,
    PRIMARY KEY(session_ref, number, since_ms)
) WITHOUT ROWID;
CREATE INDEX runner_part_number_mid ON runner_part_number(session_ref, mid);
CREATE TABLE runner_reply_view (
    session_ref TEXT NOT NULL,
    mid TEXT NOT NULL,
    view TEXT NOT NULL,
    PRIMARY KEY(session_ref, mid)
) WITHOUT ROWID;
CREATE TABLE runner_compaction_progress (
    session_ref TEXT PRIMARY KEY NOT NULL,
    outbox TEXT NOT NULL,
    setup TEXT NOT NULL,
    requests TEXT NOT NULL
);
CREATE TABLE runner_statement_seq (
    session_ref TEXT PRIMARY KEY NOT NULL,
    reserved_through INTEGER NOT NULL
);
CREATE TABLE harness_runner_routing_admissions (
    seq INTEGER PRIMARY KEY,
    session_ref TEXT NOT NULL,
    run_id TEXT NOT NULL,
    admission_id TEXT NOT NULL,
    module TEXT NOT NULL,
    provider TEXT NOT NULL,
    model TEXT NOT NULL,
    account TEXT NOT NULL,
    head_turn INTEGER NOT NULL,
    origin TEXT,
    limited INTEGER NOT NULL DEFAULT 0,
    UNIQUE (module, admission_id)
);
CREATE INDEX harness_runner_routing_admissions_session
    ON harness_runner_routing_admissions (session_ref);
CREATE TABLE runner_move_cut (
    cut_id TEXT PRIMARY KEY NOT NULL,
    refs TEXT NOT NULL,
    step TEXT NOT NULL
) WITHOUT ROWID;
CREATE TABLE runner_move_reply (
    cut_id TEXT NOT NULL REFERENCES runner_move_cut(cut_id) ON DELETE CASCADE,
    op TEXT NOT NULL,
    request TEXT NOT NULL,
    reply TEXT NOT NULL,
    PRIMARY KEY (cut_id, op)
) WITHOUT ROWID;
CREATE TABLE runner_move_freeze (
    session_ref TEXT PRIMARY KEY NOT NULL,
    cut_id TEXT NOT NULL REFERENCES runner_move_cut(cut_id) ON DELETE CASCADE,
    runner_session TEXT NOT NULL,
    native_session TEXT NOT NULL
) WITHOUT ROWID;
CREATE INDEX runner_move_freeze_cut ON runner_move_freeze (cut_id);
CREATE TABLE harness_runner_pending_import (
    session_ref TEXT PRIMARY KEY NOT NULL,
    snapshot BLOB NOT NULL
) WITHOUT ROWID;
CREATE TABLE harness_runner_imported_display (
    session_ref TEXT NOT NULL,
    kind TEXT NOT NULL,
    id TEXT NOT NULL,
    facts TEXT NOT NULL,
    PRIMARY KEY (session_ref, kind, id)
) WITHOUT ROWID;
CREATE TABLE harness_runner_imported_media (
    session_ref TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    mids TEXT NOT NULL,
    mime TEXT NOT NULL,
    size INTEGER NOT NULL,
    content BLOB NOT NULL,
    PRIMARY KEY (session_ref, sha256)
) WITHOUT ROWID;
CREATE TABLE harness_runner_move_stream (
        session_ref TEXT PRIMARY KEY,
        container TEXT NOT NULL CHECK(container = session_ref),
        harness TEXT NOT NULL,
        native_session TEXT NOT NULL,
        host_version TEXT NOT NULL,
        stream_end INTEGER NOT NULL,
        hash_state TEXT NOT NULL,
        position TEXT NOT NULL,
        unconfirmed TEXT NOT NULL,
        partial TEXT,
        retention TEXT,
        cloud_end INTEGER NOT NULL,
        covered INTEGER NOT NULL,
        updated_at_ms INTEGER NOT NULL,
        first_fill_end INTEGER
    ) WITHOUT ROWID;
CREATE TABLE harness_runner_move_stream_id (
        session_ref TEXT NOT NULL,
        record_id TEXT NOT NULL,
        bytes INTEGER NOT NULL,
        digest TEXT NOT NULL,
        put_at INTEGER NOT NULL,
        removed_at INTEGER,
        PRIMARY KEY(session_ref, record_id)
    ) WITHOUT ROWID;
CREATE TABLE runner_move_receive (
    session_ref TEXT PRIMARY KEY NOT NULL,
    cut_id TEXT NOT NULL REFERENCES runner_move_cut(cut_id) ON DELETE CASCADE,
    native_session TEXT NOT NULL UNIQUE,
    metadata TEXT NOT NULL,
    started INTEGER NOT NULL DEFAULT 0
) WITHOUT ROWID;
CREATE INDEX runner_move_receive_cut ON runner_move_receive(cut_id);
CREATE TABLE harness_runner_stream_discard (
    session_ref TEXT PRIMARY KEY,
    agent_id TEXT NOT NULL,
    active_container TEXT,
    legacy_container TEXT,
    first_deleted_at_ms INTEGER,
    confirmed INTEGER NOT NULL DEFAULT 0,
    due_at_ms INTEGER,
    failures INTEGER NOT NULL DEFAULT 0,
    warning TEXT
) WITHOUT ROWID;
CREATE INDEX harness_runner_stream_discard_due
    ON harness_runner_stream_discard (due_at_ms) WHERE due_at_ms IS NOT NULL;
CREATE INDEX harness_runner_stream_discard_confirmed
    ON harness_runner_stream_discard (session_ref) WHERE confirmed = 1;
CREATE INDEX harness_runner_stream_discard_warning
    ON harness_runner_stream_discard (session_ref) WHERE warning IS NOT NULL;
CREATE TABLE harness_runner_media_boundary (
    session_ref TEXT PRIMARY KEY,
    ordinal INTEGER NOT NULL CHECK(ordinal >= 0)
) WITHOUT ROWID;
CREATE TABLE harness_runner_legacy_discard (
    head_ref TEXT NOT NULL,
    container TEXT NOT NULL,
    attempted_at_ms INTEGER NOT NULL,
    due_at_ms INTEGER,
    failures INTEGER NOT NULL,
    discarded INTEGER NOT NULL,
    PRIMARY KEY (head_ref, container)
) WITHOUT ROWID;
CREATE INDEX harness_runner_legacy_discard_attempted ON harness_runner_legacy_discard (attempted_at_ms);
CREATE INDEX harness_runner_tool_call_prune
    ON harness_runner_tool_call(session_ref, changed_at) WHERE state='tombstone';
CREATE TABLE harness_runner_retirement_erase (
    session_ref TEXT PRIMARY KEY NOT NULL,
    next_table TEXT NOT NULL DEFAULT ''
) WITHOUT ROWID;
CREATE TRIGGER runner_retirement_erase_before_activation
BEFORE UPDATE OF retired ON runner_retention
WHEN NEW.retired=0 AND EXISTS (
    SELECT 1 FROM harness_runner_retirement_erase WHERE session_ref=NEW.session
)
BEGIN
    SELECT RAISE(ABORT, 'retired session erasure pending');
END;
CREATE INDEX harness_delivery_session ON harness_delivery(session);
CREATE TABLE thalamus_import_receipt (
    op TEXT NOT NULL,
    request_key TEXT NOT NULL,
    request_digest TEXT NOT NULL,
    reply TEXT NOT NULL,
    PRIMARY KEY (op, request_key)
) WITHOUT ROWID;
CREATE TABLE thalamus_import_claim (
    harness TEXT NOT NULL,
    session TEXT NOT NULL,
    request_key TEXT NOT NULL UNIQUE,
    request_digest TEXT NOT NULL,
    session_ref_new TEXT NOT NULL,
    phase TEXT NOT NULL CHECK (phase IN ('claimed', 'prepared', 'installed')),
    image_sha256 TEXT,
    list_sha256 TEXT,
    entries_sha256 TEXT,
    ranges_sha256 TEXT,
    fingerprint TEXT,
    CHECK (phase = 'claimed' OR (image_sha256 IS NOT NULL AND list_sha256 IS NOT NULL
        AND entries_sha256 IS NOT NULL AND ranges_sha256 IS NOT NULL AND fingerprint IS NOT NULL)),
    PRIMARY KEY (harness, session)
) WITHOUT ROWID;
CREATE TABLE thalamus_import_installed (
    session_ref_new TEXT PRIMARY KEY NOT NULL,
    harness TEXT NOT NULL,
    session TEXT NOT NULL,
    native_session TEXT NOT NULL,
    folder TEXT NOT NULL,
    list_id TEXT NOT NULL UNIQUE,
    list_path TEXT NOT NULL,
    entries_path TEXT NOT NULL,
    bytes INTEGER NOT NULL CHECK (bytes >= 0),
    sha256 TEXT NOT NULL,
    tag_floor INTEGER NOT NULL CHECK (tag_floor >= 0),
    tag_highest INTEGER CHECK (tag_highest > tag_floor),
    installed_at_ms INTEGER NOT NULL,
    view_receipt TEXT,
    UNIQUE (harness, session)
) WITHOUT ROWID;
CREATE TABLE thalamus_import_range (
    session_ref_new TEXT NOT NULL REFERENCES thalamus_import_installed(session_ref_new) ON DELETE CASCADE,
    mid TEXT NOT NULL,
    low INTEGER,
    high INTEGER,
    CHECK ((low IS NULL AND high IS NULL) OR
           (low IS NOT NULL AND high IS NOT NULL AND low > 0 AND high >= low)),
    PRIMARY KEY (session_ref_new, mid)
) WITHOUT ROWID;
CREATE TABLE harness_runner_budget_release (
    hold_id TEXT PRIMARY KEY NOT NULL,
    scope TEXT,
    expires_at_ms INTEGER NOT NULL,
    due_ms INTEGER NOT NULL DEFAULT 0,
    backoff_ms INTEGER NOT NULL DEFAULT 30000
) WITHOUT ROWID;
CREATE INDEX harness_runner_budget_release_due ON harness_runner_budget_release(due_ms, hold_id);
CREATE TABLE harness_runner_held_step (
    session_ref TEXT NOT NULL,
    mid TEXT NOT NULL,
    step_ref TEXT,
    run_id TEXT NOT NULL,
    step_number INTEGER NOT NULL,
    provider TEXT NOT NULL,
    model TEXT NOT NULL,
    usage TEXT NOT NULL,
    admission_id TEXT NOT NULL,
    PRIMARY KEY (session_ref, mid)
) WITHOUT ROWID;
CREATE UNIQUE INDEX harness_runner_held_step_number ON harness_runner_held_step(session_ref, run_id, step_number);
CREATE INDEX harness_runner_held_step_ref ON harness_runner_held_step(session_ref, step_ref) WHERE step_ref IS NOT NULL;
CREATE TABLE harness_runner_payer_pending_run (
    session_ref TEXT NOT NULL,
    response_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    PRIMARY KEY (session_ref, response_id),
    FOREIGN KEY (session_ref, response_id)
        REFERENCES harness_runner_payer_awaiting(session_ref, response_id) ON DELETE CASCADE
) WITHOUT ROWID;
CREATE TABLE thalamus_block_order (
    session_ref TEXT NOT NULL,
    mid TEXT NOT NULL,
    orders TEXT NOT NULL,
    signature TEXT NOT NULL,
    PRIMARY KEY (session_ref, mid)
) WITHOUT ROWID;
CREATE TABLE harness_runner_stopped_step (
    session_ref TEXT NOT NULL,
    mid TEXT NOT NULL,
    run_id TEXT NOT NULL,
    request_id TEXT,
    response_id TEXT,
    step_ref TEXT,
    facts TEXT NOT NULL,
    PRIMARY KEY (session_ref, mid)
) WITHOUT ROWID;
CREATE INDEX harness_runner_stopped_step_ref ON harness_runner_stopped_step(session_ref, step_ref) WHERE step_ref IS NOT NULL;
CREATE INDEX harness_runner_stopped_step_request ON harness_runner_stopped_step(session_ref, request_id) WHERE request_id IS NOT NULL;
CREATE INDEX harness_runner_stopped_step_response ON harness_runner_stopped_step(session_ref, response_id) WHERE response_id IS NOT NULL;
CREATE INDEX harness_runner_stopped_step_run ON harness_runner_stopped_step(session_ref, run_id);
CREATE INDEX harness_runner_call_message
    ON harness_runner_call(session_ref, native_mid);
CREATE INDEX harness_runner_submit_run
    ON harness_runner_run(session_ref)
    WHERE json_extract(summary,'$.structured_request.mode')='submit_tool';
CREATE TABLE thalamus_import_preparation (
    prepare_id TEXT PRIMARY KEY NOT NULL,
    request_key TEXT NOT NULL UNIQUE,
    request_digest TEXT NOT NULL,
    import_id TEXT NOT NULL,
    harness TEXT NOT NULL,
    session TEXT NOT NULL,
    tag_floor INTEGER NOT NULL CHECK (tag_floor >= 0),
    state TEXT NOT NULL CHECK (state IN ('preparing', 'ready', 'claimed', 'gone')),
    ended TEXT CHECK (ended IN ('discarded', 'expired', 'abandoned')),
    released INTEGER NOT NULL DEFAULT 0 CHECK (released IN (0, 1)),
    cleaned INTEGER NOT NULL DEFAULT 0 CHECK (cleaned IN (0, 1)),
    retry_at_ms INTEGER NOT NULL DEFAULT 0,
    expires_at_ms INTEGER,
    image_sha256 TEXT,
    list_sha256 TEXT,
    entries_sha256 TEXT,
    ranges_sha256 TEXT,
    fingerprint TEXT,
    install_key TEXT,
    CHECK (state IN ('preparing', 'gone') OR (expires_at_ms IS NOT NULL
        AND image_sha256 IS NOT NULL AND list_sha256 IS NOT NULL AND entries_sha256 IS NOT NULL
        AND ranges_sha256 IS NOT NULL AND fingerprint IS NOT NULL)),
    CHECK ((state = 'claimed') = (install_key IS NOT NULL)),
    CHECK ((state = 'gone') = (ended IS NOT NULL)),
    CHECK (released = 0 OR state = 'claimed')
) WITHOUT ROWID;
CREATE UNIQUE INDEX thalamus_import_preparation_live
    ON thalamus_import_preparation (harness, session) WHERE state IN ('preparing', 'ready');
CREATE INDEX thalamus_import_preparation_due
    ON thalamus_import_preparation (state, cleaned, released, retry_at_ms, expires_at_ms);
CREATE INDEX thalamus_import_preparation_install_key
    ON thalamus_import_preparation (install_key) WHERE install_key IS NOT NULL;
CREATE TABLE thalamus_import_pending_cleanup (
    digest TEXT PRIMARY KEY NOT NULL,
    harness TEXT NOT NULL,
    session TEXT NOT NULL,
    retry_at_ms INTEGER NOT NULL,
    refusal_key TEXT
) WITHOUT ROWID;
CREATE INDEX thalamus_import_pending_cleanup_due
    ON thalamus_import_pending_cleanup (retry_at_ms, digest);
CREATE TABLE harness_runner_tool_result (
    session_ref TEXT NOT NULL,
    call_key TEXT NOT NULL CHECK(length(call_key)>0),
    result_format TEXT,
    incarnation TEXT,
    dispatches INTEGER,
    provider_key TEXT,
    lines_omitted INTEGER CHECK(lines_omitted>=0),
    bytes_omitted INTEGER CHECK(bytes_omitted>=0),
    result_mid TEXT,
    result_part TEXT,
    PRIMARY KEY(session_ref,call_key),
    CHECK((result_format IS NULL) = (incarnation IS NULL)
      AND (result_format IS NULL) = (dispatches IS NULL)
      AND (result_format IS NULL) = (provider_key IS NULL)),
    CHECK((lines_omitted IS NULL) = (bytes_omitted IS NULL)),
    CHECK((result_mid IS NULL) = (result_part IS NULL))
) WITHOUT ROWID;
CREATE INDEX harness_runner_tool_result_by_part
    ON harness_runner_tool_result(session_ref,result_mid,result_part)
    WHERE result_mid IS NOT NULL;
CREATE TRIGGER harness_runner_tool_result_drop_proof
    AFTER DELETE ON harness_runner_tool_call
    BEGIN
        DELETE FROM harness_runner_tool_result
        WHERE session_ref=OLD.session_ref AND call_key=OLD.call_key AND lines_omitted IS NULL
          AND NOT EXISTS (SELECT 1 FROM harness_runner_yielded_call
                          WHERE session_ref=OLD.session_ref AND call_key=OLD.call_key AND noticed_at IS NULL);
    END;
CREATE INDEX harness_runner_tool_call_recovery
    ON harness_runner_tool_call(session_ref, state, changed_at)
    WHERE state != 'tombstone';
CREATE INDEX harness_delivery_in_flight
    ON harness_delivery(id) WHERE state IN ('handed_to_host','outcome_unknown');
CREATE INDEX harness_runner_run_by_id ON harness_runner_run(run_id);
CREATE INDEX harness_runner_unsettled_run ON harness_runner_run(session_ref) WHERE -- Keep this migration predicate and the reader in lockstep. Missing summaries and
-- unknown states are not evidence that the session is idle.
(COALESCE(json_extract(summary,'$.state') IN ('completed','interrupted','cancelled',
 'error','max_steps','context_ceiling','retracted'),0)=0
 OR COALESCE(json_array_length(summary,'$.held_calls'),0)>0)
;
CREATE INDEX harness_runner_unsettled_send ON harness_runner_send(session_ref) WHERE -- Skip only receipts whose settled state is conclusive. The Delivered decoder checks
-- duplicate fields and validates an imported call's source module ID (call_carrier).
-- Check the object type before applying json_remove to avoid reparsing strings.
CASE
 WHEN json_extract(record,'$.reconcile_deadline_ms') IS NOT NULL THEN 1
 WHEN json_extract(record,'$.state') IN ('retracted','superseded','expired') THEN 0
 WHEN json_extract(record,'$.state') IS NOT 'accepted' THEN 1
 WHEN json_type(record,'$.delivered') IS NOT 'object' THEN 1
 WHEN json_extract(record,'$.delivered.as') IN ('step','turn','unknown','not_sent')
  AND COALESCE(json_type(record,'$.delivered.ref'),'text')='text'
  AND COALESCE(json_type(record,'$.delivered.call_key'),'text')='text'
  AND json_remove(json_extract(record,'$.delivered'),'$.as','$.ref','$.call_key')='{}'
 THEN 0 ELSE 1 END = 1
;
CREATE TABLE harness_runner_closed_part (
    part TEXT PRIMARY KEY,
    first INTEGER NOT NULL,
    tag_before INTEGER NOT NULL,
    reference TEXT,
    damaged TEXT,
    changed_at INTEGER NOT NULL,
    collect_at INTEGER
) WITHOUT ROWID;
CREATE INDEX harness_runner_closed_part_collect ON harness_runner_closed_part(collect_at)
    WHERE collect_at IS NOT NULL;
CREATE TABLE harness_runner_closed_session (
    session_ref TEXT PRIMARY KEY,
    part TEXT NOT NULL,
    first INTEGER NOT NULL,
    last INTEGER,
    undo_floor INTEGER NOT NULL,
    earlier TEXT NOT NULL,
    given TEXT
) WITHOUT ROWID;
CREATE INDEX harness_runner_closed_session_part ON harness_runner_closed_session(part);
CREATE TABLE harness_runner_sealed_move (
    cut_id TEXT PRIMARY KEY,
    move_id TEXT NOT NULL,
    source TEXT NOT NULL UNIQUE,
    frozen TEXT,
    left_at INTEGER
) WITHOUT ROWID;
CREATE INDEX harness_runner_sealed_move_id ON harness_runner_sealed_move(move_id);
CREATE TABLE harness_runner_sealed_package (
    package_id TEXT PRIMARY KEY,
    cut_id TEXT NOT NULL,
    reader TEXT NOT NULL,
    bytes INTEGER NOT NULL,
    sha256 TEXT NOT NULL,
    entries INTEGER NOT NULL,
    media_count INTEGER NOT NULL,
    media_bytes INTEGER NOT NULL,
    created_at INTEGER NOT NULL
) WITHOUT ROWID;
CREATE INDEX harness_runner_sealed_package_cut ON harness_runner_sealed_package(cut_id);
CREATE TABLE harness_runner_sealed_reply (
    route TEXT NOT NULL,
    request_key TEXT NOT NULL,
    request TEXT NOT NULL,
    reply TEXT NOT NULL,
    answered_at INTEGER NOT NULL,
    PRIMARY KEY (route, request_key)
) WITHOUT ROWID;
CREATE TABLE harness_runner_moved_message (
    session_ref TEXT NOT NULL,
    mid TEXT NOT NULL,
    written_at INTEGER NOT NULL,
    sender TEXT,
    send_id TEXT,
    client_message_id TEXT,
    beside TEXT,
    PRIMARY KEY (session_ref, mid)
) WITHOUT ROWID;
CREATE INDEX harness_runner_moved_message_send ON harness_runner_moved_message(session_ref, sender, send_id) WHERE send_id IS NOT NULL;
CREATE INDEX harness_runner_moved_message_client ON harness_runner_moved_message(session_ref, sender, client_message_id) WHERE client_message_id IS NOT NULL;
CREATE TABLE harness_runner_client_message (
    session_ref TEXT NOT NULL,
    sender TEXT NOT NULL,
    named_by TEXT NOT NULL,
    id TEXT NOT NULL,
    mid TEXT NOT NULL,
    text_sha256 TEXT,
    PRIMARY KEY (session_ref, sender, named_by, id)
) WITHOUT ROWID;
CREATE INDEX harness_runner_send_client ON harness_runner_send(session_ref, json_extract(record,'$.client_message_id'))
    WHERE json_extract(record,'$.client_message_id') IS NOT NULL;
CREATE INDEX harness_runner_closed_part_locator ON harness_runner_closed_part(json_extract(reference,'$.locator'));
CREATE TABLE harness_runner_live_name (
    session_ref TEXT NOT NULL,
    mid TEXT NOT NULL,
    live_id TEXT NOT NULL,
    PRIMARY KEY (session_ref, mid)
) WITHOUT ROWID;
CREATE TABLE harness_runner_pre_tool (
    session_ref TEXT NOT NULL,
    call_key TEXT NOT NULL CHECK(length(call_key)>0),
    record TEXT NOT NULL,
    PRIMARY KEY(session_ref,call_key)
) WITHOUT ROWID;
CREATE TABLE harness_runner_post_tool (
    provider TEXT NOT NULL,
    provider_key TEXT NOT NULL CHECK(length(provider_key)>0),
    session_ref TEXT NOT NULL,
    call_key TEXT NOT NULL CHECK(length(call_key)>0),
    record TEXT NOT NULL,
    PRIMARY KEY(provider,provider_key)
) WITHOUT ROWID;
CREATE INDEX harness_runner_post_tool_by_call
    ON harness_runner_post_tool(session_ref,call_key);
CREATE TRIGGER harness_runner_post_tool_drop
    AFTER DELETE ON harness_runner_tool_call
    BEGIN
        DELETE FROM harness_runner_post_tool
        WHERE session_ref=OLD.session_ref AND call_key=OLD.call_key
          AND NOT EXISTS (SELECT 1 FROM harness_runner_yielded_call
                          WHERE session_ref=OLD.session_ref AND call_key=OLD.call_key AND noticed_at IS NULL);
    END;
CREATE TABLE harness_runner_step_picture (
    session_ref TEXT NOT NULL,
    mid TEXT NOT NULL,
    place INTEGER NOT NULL,
    step_digest TEXT NOT NULL,
    owner TEXT NOT NULL CHECK (owner IN ('person','tool')),
    line INTEGER,
    mime TEXT NOT NULL,
    size INTEGER NOT NULL,
    sha256 TEXT NOT NULL,
    width INTEGER,
    height INTEGER,
    body_digest TEXT NOT NULL,
    part_digest TEXT NOT NULL,
    PRIMARY KEY (session_ref, mid, place)
) WITHOUT ROWID;
CREATE INDEX harness_runner_step_picture_bytes ON harness_runner_step_picture(session_ref, sha256);
CREATE TABLE harness_runner_journal_position (
    stream TEXT NOT NULL,
    session_ref TEXT NOT NULL,
    stream_end INTEGER NOT NULL,
    positions TEXT NOT NULL,
    PRIMARY KEY(stream, session_ref)
) WITHOUT ROWID;
CREATE TABLE harness_runner_bring_back (
    session_ref TEXT PRIMARY KEY,
    state TEXT NOT NULL,
    used_at_ms INTEGER NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    due_at_ms INTEGER NOT NULL DEFAULT 0,
    code TEXT,
    reason TEXT
) WITHOUT ROWID;
CREATE TABLE harness_runner_bring_back_owed (
    id INTEGER PRIMARY KEY CHECK (id = 1)
);
CREATE TABLE harness_runner_stream_version (
    session_ref TEXT PRIMARY KEY,
    stream_end INTEGER NOT NULL,
    version TEXT NOT NULL
) WITHOUT ROWID;
CREATE INDEX harness_runner_open_turn_note
    ON harness_runner_send(session_ref,
        CASE WHEN instr(json_extract(record,'$.ordered.tool_result.call_key'), json_extract(record,'$.ordered.tool_result.mid')||'/')=1
             THEN substr(json_extract(record,'$.ordered.tool_result.call_key'), length(json_extract(record,'$.ordered.tool_result.mid'))+2)
             ELSE json_extract(record,'$.ordered.tool_result.call_key') END)
    WHERE json_extract(record,'$.ordered.landed_as') IN ('turn_system','turn_system_cleared')
      AND json_extract(record,'$.ordered.turn_note_skipped') IS NULL;
CREATE INDEX harness_runner_ride_without_ref
    ON harness_runner_send(session_ref, json_extract(record,'$.ordered.tool_result.mid'))
    WHERE json_extract(record,'$.ordered.tool_result') IS NOT NULL
      AND json_extract(record,'$.delivered.as')='step'
      AND json_extract(record,'$.delivered.ref') IS NULL;
CREATE TRIGGER retention_harness_shim_message_INSERT BEFORE INSERT ON harness_shim_message WHEN EXISTS(SELECT 1 FROM harness_runner_retired_native WHERE native_id=NEW.session) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_shim_message_UPDATE BEFORE UPDATE ON harness_shim_message WHEN EXISTS(SELECT 1 FROM harness_runner_retired_native WHERE native_id=NEW.session) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_shim_cursor_INSERT BEFORE INSERT ON harness_shim_cursor WHEN EXISTS(SELECT 1 FROM harness_runner_retired_native WHERE native_id=NEW.session) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_shim_cursor_UPDATE BEFORE UPDATE ON harness_shim_cursor WHEN EXISTS(SELECT 1 FROM harness_runner_retired_native WHERE native_id=NEW.session) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_send_INSERT BEFORE INSERT ON harness_runner_send WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) OR EXISTS(SELECT 1 FROM harness_runner_tombstone WHERE session_ref=NEW.session_ref AND lineage=json_extract(NEW.record,'$.lineage')) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_send_UPDATE BEFORE UPDATE ON harness_runner_send WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) OR EXISTS(SELECT 1 FROM harness_runner_tombstone WHERE session_ref=NEW.session_ref AND lineage=json_extract(NEW.record,'$.lineage')) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_lineage_INSERT BEFORE INSERT ON harness_runner_lineage WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) OR EXISTS(SELECT 1 FROM harness_runner_tombstone WHERE session_ref=NEW.session_ref AND lineage=NEW.lineage) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_lineage_UPDATE BEFORE UPDATE ON harness_runner_lineage WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) OR EXISTS(SELECT 1 FROM harness_runner_tombstone WHERE session_ref=NEW.session_ref AND lineage=NEW.lineage) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_send_notice_position_INSERT BEFORE INSERT ON harness_send_notice_position WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_send_notice_position_UPDATE BEFORE UPDATE ON harness_send_notice_position WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_send_notice_sequence_INSERT BEFORE INSERT ON harness_send_notice_sequence WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_send_notice_sequence_UPDATE BEFORE UPDATE ON harness_send_notice_sequence WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_output_ref_set_INSERT BEFORE INSERT ON harness_runner_output_ref_set WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_output_ref_set_UPDATE BEFORE UPDATE ON harness_runner_output_ref_set WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_output_ref_content_INSERT BEFORE INSERT ON harness_runner_output_ref_content WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_output_ref_content_UPDATE BEFORE UPDATE ON harness_runner_output_ref_content WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_output_ref_request_INSERT BEFORE INSERT ON harness_runner_output_ref_request WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_output_ref_request_UPDATE BEFORE UPDATE ON harness_runner_output_ref_request WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_output_ref_catalog_INSERT BEFORE INSERT ON harness_runner_output_ref_catalog WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_output_ref_catalog_UPDATE BEFORE UPDATE ON harness_runner_output_ref_catalog WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_call_dispatch_INSERT BEFORE INSERT ON harness_runner_call_dispatch WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_call_dispatch_UPDATE BEFORE UPDATE ON harness_runner_call_dispatch WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_tool_result_INSERT BEFORE INSERT ON harness_runner_tool_result WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_tool_result_UPDATE BEFORE UPDATE ON harness_runner_tool_result WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_call_times_INSERT BEFORE INSERT ON harness_runner_call_times WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_call_times_UPDATE BEFORE UPDATE ON harness_runner_call_times WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_tool_call_INSERT BEFORE INSERT ON harness_runner_tool_call WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_tool_call_UPDATE BEFORE UPDATE ON harness_runner_tool_call WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_pre_tool_INSERT BEFORE INSERT ON harness_runner_pre_tool WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_pre_tool_UPDATE BEFORE UPDATE ON harness_runner_pre_tool WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_post_tool_INSERT BEFORE INSERT ON harness_runner_post_tool WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_post_tool_UPDATE BEFORE UPDATE ON harness_runner_post_tool WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_yielded_call_INSERT BEFORE INSERT ON harness_runner_yielded_call WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_yielded_call_UPDATE BEFORE UPDATE ON harness_runner_yielded_call WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_provider_notice_key_INSERT BEFORE INSERT ON harness_runner_provider_notice_key WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_provider_notice_key_UPDATE BEFORE UPDATE ON harness_runner_provider_notice_key WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_signed_floor_INSERT BEFORE INSERT ON harness_runner_signed_floor WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_signed_floor_UPDATE BEFORE UPDATE ON harness_runner_signed_floor WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_offered_tools_INSERT BEFORE INSERT ON harness_runner_offered_tools WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_offered_tools_UPDATE BEFORE UPDATE ON harness_runner_offered_tools WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_stop_all_INSERT BEFORE INSERT ON harness_runner_stop_all WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_stop_all_UPDATE BEFORE UPDATE ON harness_runner_stop_all WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_request_answers_INSERT BEFORE INSERT ON harness_runner_request_answers WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_request_answers_UPDATE BEFORE UPDATE ON harness_runner_request_answers WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_run_request_facts_INSERT BEFORE INSERT ON harness_runner_run_request_facts WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_run_request_facts_UPDATE BEFORE UPDATE ON harness_runner_run_request_facts WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_step_refusals_INSERT BEFORE INSERT ON harness_runner_step_refusals WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_step_refusals_UPDATE BEFORE UPDATE ON harness_runner_step_refusals WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_report_acks_INSERT BEFORE INSERT ON harness_runner_report_acks WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_report_acks_UPDATE BEFORE UPDATE ON harness_runner_report_acks WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_routing_admissions_INSERT BEFORE INSERT ON harness_runner_routing_admissions WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_routing_admissions_UPDATE BEFORE UPDATE ON harness_runner_routing_admissions WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_deferred_interrupts_INSERT BEFORE INSERT ON harness_runner_deferred_interrupts WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_deferred_interrupts_UPDATE BEFORE UPDATE ON harness_runner_deferred_interrupts WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_restore_calls_INSERT BEFORE INSERT ON harness_runner_restore_calls WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_restore_calls_UPDATE BEFORE UPDATE ON harness_runner_restore_calls WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_resync_INSERT BEFORE INSERT ON harness_runner_resync WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_resync_UPDATE BEFORE UPDATE ON harness_runner_resync WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_retired_source_INSERT BEFORE INSERT ON harness_runner_retired_source WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_retired_source_UPDATE BEFORE UPDATE ON harness_runner_retired_source WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_window_transport_INSERT BEFORE INSERT ON harness_runner_window_transport WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_window_transport_UPDATE BEFORE UPDATE ON harness_runner_window_transport WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_window_view_INSERT BEFORE INSERT ON harness_runner_window_view WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) OR EXISTS(SELECT 1 FROM harness_runner_tombstone WHERE session_ref=NEW.session_ref AND lineage=NEW.lineage) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_window_view_UPDATE BEFORE UPDATE ON harness_runner_window_view WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) OR EXISTS(SELECT 1 FROM harness_runner_tombstone WHERE session_ref=NEW.session_ref AND lineage=NEW.lineage) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_mid_owner_INSERT BEFORE INSERT ON harness_runner_mid_owner WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) OR NOT EXISTS(SELECT 1 FROM harness_runner_run r WHERE r.session_ref=NEW.session_ref AND r.run_id=NEW.run_id) OR EXISTS(SELECT 1 FROM harness_runner_run r JOIN harness_runner_tombstone t ON t.session_ref=r.session_ref AND t.lineage=json_extract(r.record,'$.lineage') WHERE r.session_ref=NEW.session_ref AND r.run_id=NEW.run_id) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_mid_owner_UPDATE BEFORE UPDATE ON harness_runner_mid_owner WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) OR NOT EXISTS(SELECT 1 FROM harness_runner_run r WHERE r.session_ref=NEW.session_ref AND r.run_id=NEW.run_id) OR EXISTS(SELECT 1 FROM harness_runner_run r JOIN harness_runner_tombstone t ON t.session_ref=r.session_ref AND t.lineage=json_extract(r.record,'$.lineage') WHERE r.session_ref=NEW.session_ref AND r.run_id=NEW.run_id) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_native_pending_INSERT BEFORE INSERT ON harness_runner_native_pending WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_native_pending_UPDATE BEFORE UPDATE ON harness_runner_native_pending WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_live_call_INSERT BEFORE INSERT ON harness_runner_live_call WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) OR NOT EXISTS(SELECT 1 FROM harness_runner_run r WHERE r.session_ref=NEW.session_ref AND r.run_id=NEW.run_id) OR EXISTS(SELECT 1 FROM harness_runner_run r JOIN harness_runner_tombstone t ON t.session_ref=r.session_ref AND t.lineage=json_extract(r.record,'$.lineage') WHERE r.session_ref=NEW.session_ref AND r.run_id=NEW.run_id) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_live_call_UPDATE BEFORE UPDATE ON harness_runner_live_call WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) OR NOT EXISTS(SELECT 1 FROM harness_runner_run r WHERE r.session_ref=NEW.session_ref AND r.run_id=NEW.run_id) OR EXISTS(SELECT 1 FROM harness_runner_run r JOIN harness_runner_tombstone t ON t.session_ref=r.session_ref AND t.lineage=json_extract(r.record,'$.lineage') WHERE r.session_ref=NEW.session_ref AND r.run_id=NEW.run_id) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_call_INSERT BEFORE INSERT ON harness_runner_call WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) OR NOT EXISTS(SELECT 1 FROM harness_runner_run r WHERE r.session_ref=NEW.session_ref AND r.run_id=NEW.run_id) OR EXISTS(SELECT 1 FROM harness_runner_run r JOIN harness_runner_tombstone t ON t.session_ref=r.session_ref AND t.lineage=json_extract(r.record,'$.lineage') WHERE r.session_ref=NEW.session_ref AND r.run_id=NEW.run_id) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_call_UPDATE BEFORE UPDATE ON harness_runner_call WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) OR NOT EXISTS(SELECT 1 FROM harness_runner_run r WHERE r.session_ref=NEW.session_ref AND r.run_id=NEW.run_id) OR EXISTS(SELECT 1 FROM harness_runner_run r JOIN harness_runner_tombstone t ON t.session_ref=r.session_ref AND t.lineage=json_extract(r.record,'$.lineage') WHERE r.session_ref=NEW.session_ref AND r.run_id=NEW.run_id) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_run_steer_INSERT BEFORE INSERT ON harness_runner_run_steer WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) OR NOT EXISTS(SELECT 1 FROM harness_runner_run r WHERE r.session_ref=NEW.session_ref AND r.run_id=NEW.run_id) OR EXISTS(SELECT 1 FROM harness_runner_run r JOIN harness_runner_tombstone t ON t.session_ref=r.session_ref AND t.lineage=json_extract(r.record,'$.lineage') WHERE r.session_ref=NEW.session_ref AND r.run_id=NEW.run_id) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_run_steer_UPDATE BEFORE UPDATE ON harness_runner_run_steer WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) OR NOT EXISTS(SELECT 1 FROM harness_runner_run r WHERE r.session_ref=NEW.session_ref AND r.run_id=NEW.run_id) OR EXISTS(SELECT 1 FROM harness_runner_run r JOIN harness_runner_tombstone t ON t.session_ref=r.session_ref AND t.lineage=json_extract(r.record,'$.lineage') WHERE r.session_ref=NEW.session_ref AND r.run_id=NEW.run_id) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_call_cursor_INSERT BEFORE INSERT ON harness_runner_call_cursor WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) OR NOT EXISTS(SELECT 1 FROM harness_runner_run r WHERE r.session_ref=NEW.session_ref AND r.run_id=NEW.run_id) OR EXISTS(SELECT 1 FROM harness_runner_run r JOIN harness_runner_tombstone t ON t.session_ref=r.session_ref AND t.lineage=json_extract(r.record,'$.lineage') WHERE r.session_ref=NEW.session_ref AND r.run_id=NEW.run_id) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_call_cursor_UPDATE BEFORE UPDATE ON harness_runner_call_cursor WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) OR NOT EXISTS(SELECT 1 FROM harness_runner_run r WHERE r.session_ref=NEW.session_ref AND r.run_id=NEW.run_id) OR EXISTS(SELECT 1 FROM harness_runner_run r JOIN harness_runner_tombstone t ON t.session_ref=r.session_ref AND t.lineage=json_extract(r.record,'$.lineage') WHERE r.session_ref=NEW.session_ref AND r.run_id=NEW.run_id) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_system_INSERT BEFORE INSERT ON harness_runner_system WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_system_UPDATE BEFORE UPDATE ON harness_runner_system WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_run_INSERT BEFORE INSERT ON harness_runner_run WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) OR EXISTS(SELECT 1 FROM harness_runner_tombstone WHERE session_ref=NEW.session_ref AND lineage=json_extract(NEW.record,'$.lineage')) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_run_UPDATE BEFORE UPDATE ON harness_runner_run WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) OR EXISTS(SELECT 1 FROM harness_runner_tombstone WHERE session_ref=NEW.session_ref AND lineage=json_extract(NEW.record,'$.lineage')) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_event_INSERT BEFORE INSERT ON harness_runner_event WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_event_UPDATE BEFORE UPDATE ON harness_runner_event WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_tool_change_INSERT BEFORE INSERT ON harness_runner_tool_change WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_tool_change_UPDATE BEFORE UPDATE ON harness_runner_tool_change WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_tool_catalog_INSERT BEFORE INSERT ON harness_runner_tool_catalog WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_tool_catalog_UPDATE BEFORE UPDATE ON harness_runner_tool_catalog WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_tool_catalog_install_INSERT BEFORE INSERT ON harness_runner_tool_catalog_install WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_tool_catalog_install_UPDATE BEFORE UPDATE ON harness_runner_tool_catalog_install WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_tool_catalog_ready_INSERT BEFORE INSERT ON harness_runner_tool_catalog_ready WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_tool_catalog_ready_UPDATE BEFORE UPDATE ON harness_runner_tool_catalog_ready WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_tool_catalog_probe_INSERT BEFORE INSERT ON harness_runner_tool_catalog_probe WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_tool_catalog_probe_UPDATE BEFORE UPDATE ON harness_runner_tool_catalog_probe WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_adopt_INSERT BEFORE INSERT ON harness_runner_adopt WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_adopt_UPDATE BEFORE UPDATE ON harness_runner_adopt WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_entry_INSERT BEFORE INSERT ON harness_runner_entry WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) OR EXISTS(SELECT 1 FROM harness_runner_tombstone WHERE session_ref=NEW.session_ref AND lineage=NEW.lineage) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_entry_UPDATE BEFORE UPDATE ON harness_runner_entry WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) OR EXISTS(SELECT 1 FROM harness_runner_tombstone WHERE session_ref=NEW.session_ref AND lineage=NEW.lineage) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_entry_media_INSERT BEFORE INSERT ON harness_runner_entry_media WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) OR EXISTS(SELECT 1 FROM harness_runner_tombstone WHERE session_ref=NEW.session_ref AND lineage=NEW.lineage) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_entry_media_UPDATE BEFORE UPDATE ON harness_runner_entry_media WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) OR EXISTS(SELECT 1 FROM harness_runner_tombstone WHERE session_ref=NEW.session_ref AND lineage=NEW.lineage) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_entry_part_INSERT BEFORE INSERT ON harness_runner_entry_part WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) OR EXISTS(SELECT 1 FROM harness_runner_tombstone WHERE session_ref=NEW.session_ref AND lineage=NEW.lineage) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_entry_part_UPDATE BEFORE UPDATE ON harness_runner_entry_part WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) OR EXISTS(SELECT 1 FROM harness_runner_tombstone WHERE session_ref=NEW.session_ref AND lineage=NEW.lineage) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_entry_fact_INSERT BEFORE INSERT ON harness_runner_entry_fact WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) OR EXISTS(SELECT 1 FROM harness_runner_tombstone WHERE session_ref=NEW.session_ref AND lineage=NEW.lineage) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_entry_fact_UPDATE BEFORE UPDATE ON harness_runner_entry_fact WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) OR EXISTS(SELECT 1 FROM harness_runner_tombstone WHERE session_ref=NEW.session_ref AND lineage=NEW.lineage) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_thalamus_block_order_INSERT BEFORE INSERT ON thalamus_block_order WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_thalamus_block_order_UPDATE BEFORE UPDATE ON thalamus_block_order WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_imported_display_INSERT BEFORE INSERT ON harness_runner_imported_display WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_imported_display_UPDATE BEFORE UPDATE ON harness_runner_imported_display WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_imported_media_INSERT BEFORE INSERT ON harness_runner_imported_media WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_imported_media_UPDATE BEFORE UPDATE ON harness_runner_imported_media WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_window_INSERT BEFORE INSERT ON harness_runner_window WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_window_UPDATE BEFORE UPDATE ON harness_runner_window WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_window_tag_INSERT BEFORE INSERT ON harness_runner_window_tag WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_window_tag_UPDATE BEFORE UPDATE ON harness_runner_window_tag WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_message_index_INSERT BEFORE INSERT ON harness_runner_message_index WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_message_index_UPDATE BEFORE UPDATE ON harness_runner_message_index WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_message_numbers_INSERT BEFORE INSERT ON harness_runner_message_numbers WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_message_numbers_UPDATE BEFORE UPDATE ON harness_runner_message_numbers WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_number_fill_INSERT BEFORE INSERT ON harness_runner_number_fill WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_number_fill_UPDATE BEFORE UPDATE ON harness_runner_number_fill WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_number_unknown_INSERT BEFORE INSERT ON harness_runner_number_unknown WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_number_unknown_UPDATE BEFORE UPDATE ON harness_runner_number_unknown WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_run_summary_INSERT BEFORE INSERT ON harness_runner_run_summary WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) OR EXISTS(SELECT 1 FROM harness_runner_tombstone WHERE session_ref=NEW.session_ref AND lineage=NEW.lineage) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_run_summary_UPDATE BEFORE UPDATE ON harness_runner_run_summary WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) OR EXISTS(SELECT 1 FROM harness_runner_tombstone WHERE session_ref=NEW.session_ref AND lineage=NEW.lineage) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_crash_edit_INSERT BEFORE INSERT ON harness_runner_crash_edit WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_crash_edit_UPDATE BEFORE UPDATE ON harness_runner_crash_edit WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_transition_INSERT BEFORE INSERT ON harness_runner_transition WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) OR EXISTS(SELECT 1 FROM harness_runner_tombstone WHERE session_ref=NEW.session_ref AND lineage=NEW.new_lineage) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_transition_UPDATE BEFORE UPDATE ON harness_runner_transition WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) OR EXISTS(SELECT 1 FROM harness_runner_tombstone WHERE session_ref=NEW.session_ref AND lineage=NEW.new_lineage) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_history_rewrite_INSERT BEFORE INSERT ON harness_runner_history_rewrite WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_history_rewrite_UPDATE BEFORE UPDATE ON harness_runner_history_rewrite WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_landing_intent_INSERT BEFORE INSERT ON harness_runner_landing_intent WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) OR EXISTS(SELECT 1 FROM harness_runner_tombstone WHERE session_ref=NEW.session_ref AND lineage=json_extract(NEW.record,'$.lineage')) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_landing_intent_UPDATE BEFORE UPDATE ON harness_runner_landing_intent WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) OR EXISTS(SELECT 1 FROM harness_runner_tombstone WHERE session_ref=NEW.session_ref AND lineage=json_extract(NEW.record,'$.lineage')) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_user_command_INSERT BEFORE INSERT ON harness_runner_user_command WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_user_command_UPDATE BEFORE UPDATE ON harness_runner_user_command WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_upload_INSERT BEFORE INSERT ON harness_runner_upload WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_upload_UPDATE BEFORE UPDATE ON harness_runner_upload WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_upload_send_INSERT BEFORE INSERT ON harness_runner_upload_send WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_upload_send_UPDATE BEFORE UPDATE ON harness_runner_upload_send WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_upload_chunk_INSERT BEFORE INSERT ON harness_runner_upload_chunk WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_upload_chunk_UPDATE BEFORE UPDATE ON harness_runner_upload_chunk WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_upload_digest_INSERT BEFORE INSERT ON harness_runner_upload_digest WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_upload_digest_UPDATE BEFORE UPDATE ON harness_runner_upload_digest WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_media_INSERT BEFORE INSERT ON harness_runner_media WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) OR EXISTS(SELECT 1 FROM harness_runner_tombstone WHERE session_ref=NEW.session_ref AND lineage=NEW.lineage) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_media_UPDATE BEFORE UPDATE ON harness_runner_media WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) OR EXISTS(SELECT 1 FROM harness_runner_tombstone WHERE session_ref=NEW.session_ref AND lineage=NEW.lineage) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_media_boundary_INSERT BEFORE INSERT ON harness_runner_media_boundary WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_media_boundary_UPDATE BEFORE UPDATE ON harness_runner_media_boundary WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_usage_step_INSERT BEFORE INSERT ON harness_runner_usage_step WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_usage_step_UPDATE BEFORE UPDATE ON harness_runner_usage_step WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_held_step_INSERT BEFORE INSERT ON harness_runner_held_step WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_held_step_UPDATE BEFORE UPDATE ON harness_runner_held_step WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_stopped_step_INSERT BEFORE INSERT ON harness_runner_stopped_step WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_stopped_step_UPDATE BEFORE UPDATE ON harness_runner_stopped_step WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_closed_session_INSERT BEFORE INSERT ON harness_runner_closed_session WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_closed_session_UPDATE BEFORE UPDATE ON harness_runner_closed_session WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_moved_message_INSERT BEFORE INSERT ON harness_runner_moved_message WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_moved_message_UPDATE BEFORE UPDATE ON harness_runner_moved_message WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_client_message_INSERT BEFORE INSERT ON harness_runner_client_message WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_client_message_UPDATE BEFORE UPDATE ON harness_runner_client_message WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_live_name_INSERT BEFORE INSERT ON harness_runner_live_name WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_live_name_UPDATE BEFORE UPDATE ON harness_runner_live_name WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_step_picture_INSERT BEFORE INSERT ON harness_runner_step_picture WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_step_picture_UPDATE BEFORE UPDATE ON harness_runner_step_picture WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_session_usage_INSERT BEFORE INSERT ON harness_runner_session_usage WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_session_usage_UPDATE BEFORE UPDATE ON harness_runner_session_usage WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_model_digest_INSERT BEFORE INSERT ON harness_runner_model_digest WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_model_digest_UPDATE BEFORE UPDATE ON harness_runner_model_digest WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_content_source_INSERT BEFORE INSERT ON harness_runner_content_source WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_content_source_UPDATE BEFORE UPDATE ON harness_runner_content_source WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_payer_report_INSERT BEFORE INSERT ON harness_runner_payer_report WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_payer_report_UPDATE BEFORE UPDATE ON harness_runner_payer_report WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_payer_awaiting_INSERT BEFORE INSERT ON harness_runner_payer_awaiting WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_payer_awaiting_UPDATE BEFORE UPDATE ON harness_runner_payer_awaiting WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_agent_stream_INSERT BEFORE INSERT ON harness_runner_agent_stream WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_agent_stream_UPDATE BEFORE UPDATE ON harness_runner_agent_stream WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_agent_stream_id_INSERT BEFORE INSERT ON harness_runner_agent_stream_id WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_agent_stream_id_UPDATE BEFORE UPDATE ON harness_runner_agent_stream_id WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_move_stream_INSERT BEFORE INSERT ON harness_runner_move_stream WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_move_stream_UPDATE BEFORE UPDATE ON harness_runner_move_stream WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_move_stream_id_INSERT BEFORE INSERT ON harness_runner_move_stream_id WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_move_stream_id_UPDATE BEFORE UPDATE ON harness_runner_move_stream_id WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_journal_position_INSERT BEFORE INSERT ON harness_runner_journal_position WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_journal_position_UPDATE BEFORE UPDATE ON harness_runner_journal_position WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_stream_version_INSERT BEFORE INSERT ON harness_runner_stream_version WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_harness_runner_stream_version_UPDATE BEFORE UPDATE ON harness_runner_stream_version WHEN EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.session_ref AND retired=1) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
CREATE TRIGGER retention_session_update BEFORE UPDATE ON harness_runner_session WHEN json_extract(NEW.record,'$.expired_at') IS NULL AND EXISTS(SELECT 1 FROM harness_runner_tombstone WHERE session_ref=NEW.session_ref AND lineage=json_extract(NEW.record,'$.lineage')) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;
INSERT INTO "cortexkit_schema_version" VALUES ('thalamus_high_water',1,1798297020);
INSERT INTO "cortexkit_schema_version" VALUES ('thalamus_ledger',1,1798297020);
INSERT INTO "cortexkit_schema_version" VALUES ('thalamus',1,1798297020);
INSERT INTO "cortexkit_schema_version" VALUES ('thalamus_routing_admissions',1,1798297020);
INSERT INTO "cortexkit_schema_version" VALUES ('thalamus_agent_data',1,1798297020);
INSERT INTO "cortexkit_schema_version" VALUES ('thalamus_stream_discard',1,1798297020);
INSERT INTO "cortexkit_schema_version" VALUES ('thalamus_media_boundary',1,1798297020);
INSERT INTO "cortexkit_schema_version" VALUES ('thalamus_legacy_discard',1,1798297020);
INSERT INTO "cortexkit_schema_version" VALUES ('thalamus_tool_call_prune',1,1798297020);
INSERT INTO "cortexkit_schema_version" VALUES ('thalamus_retirement_erase',1,1798297020);
INSERT INTO "cortexkit_schema_version" VALUES ('thalamus_delivery_session_index',1,1798297020);
INSERT INTO "cortexkit_schema_version" VALUES ('thalamus_import',1,1798297020);
INSERT INTO "cortexkit_schema_version" VALUES ('thalamus_budget_release',1,1798297020);
INSERT INTO "cortexkit_schema_version" VALUES ('thalamus_held_steps',1,1798297020);
INSERT INTO "cortexkit_schema_version" VALUES ('thalamus_payer_pending_run',1,1798297020);
INSERT INTO "cortexkit_schema_version" VALUES ('thalamus_block_order',1,1798297020);
INSERT INTO "cortexkit_schema_version" VALUES ('thalamus_stopped_steps',1,1798297020);
INSERT INTO "cortexkit_schema_version" VALUES ('thalamus_submit_call_index',1,1798297020);
INSERT INTO "cortexkit_schema_version" VALUES ('thalamus_import_prepare',1,1798297020);
INSERT INTO "cortexkit_schema_version" VALUES ('thalamus_tool_result',1,1798297020);
INSERT INTO "cortexkit_schema_version" VALUES ('thalamus_call_recovery',1,1798297020);
INSERT INTO "cortexkit_schema_version" VALUES ('thalamus_idle_checks',1,1798297020);
INSERT INTO "cortexkit_schema_version" VALUES ('thalamus_closed_parts',1,1798297020);
INSERT INTO "cortexkit_schema_version" VALUES ('thalamus_client_messages',1,1798297020);
INSERT INTO "cortexkit_schema_version" VALUES ('thalamus_pre_tool',1,1798297020);
INSERT INTO "cortexkit_schema_version" VALUES ('thalamus_post_tool',1,1798297020);
INSERT INTO "cortexkit_schema_version" VALUES ('thalamus_step_pictures',1,1798297020);
INSERT INTO "cortexkit_schema_version" VALUES ('thalamus_journal_position',1,1798297020);
INSERT INTO "cortexkit_schema_version" VALUES ('thalamus_bring_back',1,1798297020);
INSERT INTO "cortexkit_schema_version" VALUES ('thalamus_open_turn_notes',1,1798297020);
INSERT INTO "cortexkit_schema_version" VALUES ('thalamus_ride_refs',1,1798297020);
INSERT INTO "high_water_clock" VALUES ('runner_tags',0);
INSERT INTO "high_water_clock" VALUES ('compaction_notice',0);
INSERT INTO "high_water_clock" VALUES ('session_event',0);
INSERT INTO "high_water_clock" VALUES ('receipt_outbox',0);
INSERT INTO "high_water_clock" VALUES ('runner_lineage',0);
INSERT INTO "high_water_clock" VALUES ('runner_event_log',0);
INSERT INTO "high_water_clock" VALUES ('runner_renders',0);
INSERT INTO "high_water_marker" VALUES (0,'39d039abaabb6a35b33fceba0afefd99',1798297020355,1);
INSERT INTO "harness_agent_swap" VALUES (0);
INSERT INTO "harness_runner_display_rules" VALUES (8);
INSERT INTO "harness_runner_media_backfill_totals" VALUES (1,0,0,0,0);
