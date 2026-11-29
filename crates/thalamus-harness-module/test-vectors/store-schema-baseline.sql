-- Written from a full start of d298bf681, the store migration squash point.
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
INSERT INTO "cortexkit_schema_version" VALUES ('high_water',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('harness_ledger',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('harness_ledger',2,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('harness_ledger',3,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('harness_ledger',4,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('harness_ledger',5,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('harness_delivery_message',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('harness_delivery_handed',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('harness_delivery_landed_text',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('harness_late_results',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('harness_events',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('harness_fact_events',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('harness_runner',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('harness_runner',2,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('harness_runner',3,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('harness_runner',4,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('harness_runner',5,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('harness_runner',6,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('harness_runner',7,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('harness_runner',8,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_window',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_window',2,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_window',3,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_send_events',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_tool_changes',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_tool_catalogs',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_event_lineage',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_entry_indexes',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_history_rewrite',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_retention',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('harness_runner_cleanup',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('harness_shim',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_user_commands',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_media',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_uploads',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_session_usage',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_model_digest',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_call_identity',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_call_times',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_output_refs',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_output_ref_index',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_display_rules',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_media_backfill',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_session_parts',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_tool_calls',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_tool_call_routes',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_yielded_calls',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_deleted_calls',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_provider_notice_keys',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_stop_all',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_request_answers',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_run_request_facts',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_report_acks',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_step_refusals',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_deferred_interrupts',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_restore_calls',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_forks',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_scenario_copies',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_payer_queue',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_signed_floor',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_message_numbers',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_compaction_session',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_part_omissions',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_number_fill',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_number_unknown',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_routing_outbox',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_agent_streams',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_history_floor',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_part_numbers',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_reply_view',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_compaction_progress',1,1795959944);
INSERT INTO "cortexkit_schema_version" VALUES ('runner_statement_seq',1,1795959944);
INSERT INTO "high_water_clock" VALUES ('runner_tags',0);
INSERT INTO "high_water_clock" VALUES ('compaction_notice',0);
INSERT INTO "high_water_clock" VALUES ('session_event',0);
INSERT INTO "high_water_clock" VALUES ('receipt_outbox',0);
INSERT INTO "high_water_clock" VALUES ('runner_lineage',0);
INSERT INTO "high_water_clock" VALUES ('runner_event_log',0);
INSERT INTO "high_water_clock" VALUES ('runner_renders',0);
INSERT INTO "high_water_marker" VALUES (0,'448f9c900c34b835934696a1b3121d4f',1795959944352,1);
INSERT INTO "harness_agent_swap" VALUES (0);
INSERT INTO "harness_runner_display_rules" VALUES (6);
INSERT INTO "harness_runner_media_backfill_totals" VALUES (1,0,0,0,0);
