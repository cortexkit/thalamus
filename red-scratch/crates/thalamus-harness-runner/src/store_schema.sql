-- Version 1 of thalamus, generated from a store started by d298bf681.
CREATE TABLE IF NOT EXISTS harness_event_body (
 event_key TEXT PRIMARY KEY, event_name TEXT NOT NULL, body TEXT NOT NULL,
 digest TEXT NOT NULL, session_ref TEXT NOT NULL, agent TEXT, scope TEXT,
 retained_at INTEGER NOT NULL, published_at INTEGER);
CREATE INDEX IF NOT EXISTS harness_event_age ON harness_event_body(retained_at);
CREATE TABLE IF NOT EXISTS harness_fact_outbox (
        seq INTEGER PRIMARY KEY AUTOINCREMENT,
        event_name TEXT NOT NULL, event_id TEXT NOT NULL, body TEXT NOT NULL,
        published INTEGER NOT NULL DEFAULT 0,
        published_at_ms INTEGER,
        UNIQUE(event_name,event_id));
CREATE INDEX IF NOT EXISTS harness_fact_pending ON harness_fact_outbox(event_name,seq) WHERE published=0;
CREATE INDEX IF NOT EXISTS harness_fact_published ON harness_fact_outbox(event_name,published_at_ms) WHERE published=1;
CREATE TABLE IF NOT EXISTS harness_fact_skipped (
        event_name TEXT NOT NULL, reason TEXT NOT NULL, count INTEGER NOT NULL,
        PRIMARY KEY(event_name,reason));
CREATE TABLE IF NOT EXISTS harness_fact_metrics (
        event_name TEXT PRIMARY KEY, pending INTEGER NOT NULL DEFAULT 0,
        dropped INTEGER NOT NULL DEFAULT 0, warned_dropped INTEGER NOT NULL DEFAULT 0,
        last_warn_ms INTEGER);
CREATE TABLE IF NOT EXISTS harness_send_notice_position (
        session_ref TEXT NOT NULL, send_id TEXT NOT NULL,
        projection TEXT NOT NULL,
        PRIMARY KEY(session_ref,send_id));
CREATE TABLE IF NOT EXISTS harness_send_notice_sequence (
        session_ref TEXT PRIMARY KEY, seq INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS harness_send_notice_run ON harness_runner_send(session_ref,json_extract(record,'$.run_id'));
CREATE INDEX IF NOT EXISTS harness_send_notice_delivery ON harness_runner_send(json_extract(record,'$.delivery_id'));
CREATE TABLE IF NOT EXISTS harness_runner_tool_change (
        session_ref TEXT NOT NULL,
        call_key TEXT NOT NULL,
        wal_seq INTEGER NOT NULL,
        sub_index INTEGER NOT NULL,
        event TEXT NOT NULL,
        PRIMARY KEY(session_ref,call_key),
        UNIQUE(session_ref,wal_seq,sub_index)
    ) WITHOUT ROWID;
CREATE VIEW IF NOT EXISTS harness_runner_subscribe_event AS
        SELECT session_ref,wal_seq,sub_index,event FROM harness_runner_event
        UNION ALL
        SELECT session_ref,wal_seq,sub_index,event FROM harness_runner_tool_change;
CREATE TABLE IF NOT EXISTS harness_runner_tool_catalog (
    session_ref TEXT NOT NULL,
    provider TEXT NOT NULL,
    generation INTEGER NOT NULL,
    request TEXT NOT NULL,
    digest TEXT NOT NULL,
    PRIMARY KEY(session_ref,generation,provider)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_tool_catalog_install (
    session_ref TEXT PRIMARY KEY,
    candidate TEXT NOT NULL
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_tool_catalog_ready (
    session_ref TEXT PRIMARY KEY,
    evaluation TEXT NOT NULL
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_tool_catalog_probe (
    session_ref TEXT NOT NULL,
    provider TEXT NOT NULL,
    attempted_at_ms INTEGER NOT NULL,
    PRIMARY KEY(session_ref,provider)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS harness_runner_event_lineage ON harness_runner_event(session_ref, json_extract(event,'$.lineage_id'), wal_seq, sub_index) WHERE json_valid(event) AND json_extract(event,'$.lineage_id') IS NOT NULL;
CREATE TABLE IF NOT EXISTS harness_runner_history_rewrite (session_ref TEXT NOT NULL, history_version INTEGER NOT NULL, changed_from INTEGER, PRIMARY KEY(session_ref, history_version)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS runner_retention (session TEXT PRIMARY KEY, generation INTEGER NOT NULL, retired INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS harness_runner_cleanup (session_ref TEXT NOT NULL, lineage TEXT NOT NULL, compaction INTEGER NOT NULL, shim INTEGER NOT NULL, host INTEGER NOT NULL, PRIMARY KEY(session_ref,lineage));
CREATE TABLE IF NOT EXISTS harness_runner_retired_native (native_id TEXT PRIMARY KEY NOT NULL);
CREATE TABLE IF NOT EXISTS harness_shim_message (
    session TEXT NOT NULL,
    seq INTEGER NOT NULL,
    mid TEXT NOT NULL,
    digest TEXT NOT NULL,
    body TEXT NOT NULL,
    PRIMARY KEY (session, seq),
    UNIQUE (session, mid)
);
CREATE TABLE IF NOT EXISTS harness_shim_cursor (
    session TEXT PRIMARY KEY,
    last_seq INTEGER NOT NULL,
    last_mid TEXT NOT NULL,
    last_digest TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS harness_runner_user_command (
        session_ref TEXT NOT NULL, invocation_id TEXT NOT NULL,
        call_key TEXT NOT NULL, record TEXT NOT NULL, terminal_ms INTEGER,
        PRIMARY KEY(session_ref,invocation_id), UNIQUE(session_ref,call_key));
CREATE INDEX IF NOT EXISTS harness_runner_command_terminal
        ON harness_runner_user_command(session_ref,terminal_ms) WHERE terminal_ms IS NOT NULL;
CREATE INDEX IF NOT EXISTS harness_runner_command_due
        ON harness_runner_user_command(session_ref,json_extract(record,'$.next_pull_ms'))
        WHERE invocation_id<>'' AND terminal_ms IS NULL;
CREATE TABLE IF NOT EXISTS harness_runner_media (session_ref TEXT NOT NULL, lineage TEXT NOT NULL, sha256 TEXT NOT NULL, mid TEXT NOT NULL, path TEXT NOT NULL, mime TEXT NOT NULL, size INTEGER NOT NULL, PRIMARY KEY(session_ref,lineage,sha256,mid,path)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_upload (session_ref TEXT NOT NULL, upload_id TEXT NOT NULL, mime TEXT NOT NULL, size INTEGER NOT NULL, sha256 TEXT NOT NULL, committed_at INTEGER, received INTEGER NOT NULL DEFAULT 0, digest_state TEXT, gone INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(session_ref,upload_id));
CREATE TABLE IF NOT EXISTS harness_runner_upload_chunk (session_ref TEXT NOT NULL, upload_id TEXT NOT NULL, offset INTEGER NOT NULL, data BLOB NOT NULL, PRIMARY KEY(session_ref,upload_id,offset));
CREATE TABLE IF NOT EXISTS harness_runner_upload_send (session_ref TEXT NOT NULL, delivery_id TEXT NOT NULL, uploads TEXT NOT NULL, PRIMARY KEY(session_ref,delivery_id));
CREATE UNIQUE INDEX IF NOT EXISTS harness_runner_upload_delivery ON harness_runner_upload_send(delivery_id);
CREATE TABLE IF NOT EXISTS harness_runner_upload_digest (session_ref TEXT NOT NULL, sha256 TEXT NOT NULL, upload_id TEXT NOT NULL, delivery_id TEXT NOT NULL, PRIMARY KEY(session_ref,sha256,upload_id,delivery_id));
CREATE TABLE IF NOT EXISTS harness_runner_usage_step (session_ref TEXT NOT NULL, mid TEXT NOT NULL, PRIMARY KEY(session_ref,mid)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_session_usage (session_ref TEXT PRIMARY KEY, usage TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS harness_runner_model_digest (session_ref TEXT NOT NULL, mid TEXT NOT NULL, digest TEXT NOT NULL, PRIMARY KEY(session_ref,mid)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_call_dispatch (session_ref TEXT NOT NULL, call_key TEXT NOT NULL CHECK(length(call_key)>0), module_id TEXT NOT NULL, schema_pin TEXT NOT NULL CHECK(length(schema_pin)>0), PRIMARY KEY(session_ref,call_key)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_call_times (session_ref TEXT NOT NULL, call_key TEXT NOT NULL CHECK(length(call_key)>0), dispatched_at INTEGER, answered_at INTEGER, PRIMARY KEY(session_ref,call_key)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_output_ref_set (
        session_ref TEXT NOT NULL, set_id TEXT NOT NULL, mid TEXT NOT NULL,
        call_key TEXT NOT NULL, descriptor TEXT NOT NULL, records TEXT NOT NULL,
        PRIMARY KEY(session_ref,set_id), UNIQUE(session_ref,mid,call_key)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_output_ref_content (
        session_ref TEXT NOT NULL, sha256 TEXT NOT NULL, content BLOB NOT NULL,
        PRIMARY KEY(session_ref,sha256)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_output_ref_request (
        session_ref TEXT NOT NULL, mid TEXT NOT NULL, request TEXT NOT NULL,
        PRIMARY KEY(session_ref,mid)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_output_ref_catalog (
        session_ref TEXT NOT NULL, plan_id TEXT NOT NULL, catalog TEXT NOT NULL,
        PRIMARY KEY(session_ref,plan_id)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_output_ref_id (
        session_ref TEXT NOT NULL, ref_id TEXT NOT NULL, set_id TEXT NOT NULL,
        position INTEGER NOT NULL,
        PRIMARY KEY(session_ref,ref_id,set_id)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS harness_runner_output_ref_id_set
        ON harness_runner_output_ref_id(session_ref,set_id);
CREATE TRIGGER IF NOT EXISTS harness_runner_output_ref_id_insert
    AFTER INSERT ON harness_runner_output_ref_set BEGIN
        INSERT OR IGNORE INTO harness_runner_output_ref_id
            SELECT NEW.session_ref, json_extract(value,'$.ref_id'), NEW.set_id, key
            FROM json_each(NEW.records) WHERE json_type(value,'$.ref_id')='text';
    END;
CREATE TRIGGER IF NOT EXISTS harness_runner_output_ref_id_update
    AFTER UPDATE ON harness_runner_output_ref_set BEGIN
        DELETE FROM harness_runner_output_ref_id
            WHERE session_ref=OLD.session_ref AND set_id=OLD.set_id;
        INSERT OR IGNORE INTO harness_runner_output_ref_id
            SELECT NEW.session_ref, json_extract(value,'$.ref_id'), NEW.set_id, key
            FROM json_each(NEW.records) WHERE json_type(value,'$.ref_id')='text';
    END;
CREATE TRIGGER IF NOT EXISTS harness_runner_output_ref_id_delete
    AFTER DELETE ON harness_runner_output_ref_set BEGIN
        DELETE FROM harness_runner_output_ref_id
            WHERE session_ref=OLD.session_ref AND set_id=OLD.set_id;
    END;
CREATE TABLE IF NOT EXISTS harness_runner_display_rules (applied INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS harness_runner_resealed_replies (session_ref TEXT PRIMARY KEY) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_media_backfill (session_ref TEXT PRIMARY KEY, scanned_through INTEGER, scanned INTEGER NOT NULL DEFAULT 0) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_media_backfill_candidate (session_ref TEXT NOT NULL, mid TEXT NOT NULL, PRIMARY KEY(session_ref,mid)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_media_backfill_staged (session_ref TEXT NOT NULL, lineage TEXT NOT NULL, ordinal INTEGER NOT NULL, mid TEXT NOT NULL, entry_digest TEXT NOT NULL, digest TEXT NOT NULL, parts TEXT NOT NULL, payloads TEXT NOT NULL, media TEXT NOT NULL, PRIMARY KEY(session_ref,lineage,ordinal)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_media_backfill_totals (finished INTEGER NOT NULL, sessions INTEGER NOT NULL, messages INTEGER NOT NULL, media INTEGER NOT NULL, unread INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS harness_runner_session_part (
    digest TEXT PRIMARY KEY CHECK (length(digest) = 64),
    json TEXT NOT NULL
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_tool_call (session_ref TEXT NOT NULL, call_key TEXT NOT NULL CHECK(length(call_key)>0), tool_call_id TEXT NOT NULL, incarnation TEXT NOT NULL, provider TEXT NOT NULL, tool TEXT NOT NULL, schema_pin TEXT NOT NULL, args_digest TEXT NOT NULL, args TEXT, execution_mode TEXT, scope TEXT NOT NULL, deadline_at INTEGER NOT NULL, state TEXT NOT NULL CHECK(state IN ('dispatched','held','done','unknown','tombstone')), outcome TEXT, provider_key TEXT NOT NULL, dispatches INTEGER NOT NULL CHECK(dispatches>0), withdrawal TEXT, changed_at INTEGER NOT NULL, tool_route TEXT, PRIMARY KEY(session_ref,call_key)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS harness_runner_tool_call_open ON harness_runner_tool_call(provider,provider_key) WHERE state IN ('dispatched','held');
CREATE INDEX IF NOT EXISTS harness_runner_tool_call_model ON harness_runner_tool_call(session_ref,tool_call_id);
CREATE TABLE IF NOT EXISTS harness_runner_yielded_call (session_ref TEXT NOT NULL, call_key TEXT NOT NULL CHECK(length(call_key)>0), provider TEXT NOT NULL, provider_key TEXT NOT NULL CHECK(length(provider_key)>0), carrier TEXT NOT NULL, tool TEXT NOT NULL, scope TEXT NOT NULL, yielded_at INTEGER NOT NULL, noticed_at INTEGER, PRIMARY KEY(session_ref,call_key)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS harness_runner_yielded_call_waiting ON harness_runner_yielded_call(provider,provider_key) WHERE noticed_at IS NULL;
CREATE TABLE IF NOT EXISTS harness_runner_deleted_call (
            provider TEXT NOT NULL, call_key TEXT NOT NULL, deleted_at INTEGER NOT NULL,
            PRIMARY KEY(provider, call_key)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS harness_runner_deleted_call_expiry ON harness_runner_deleted_call(deleted_at);
CREATE TRIGGER IF NOT EXISTS harness_late_result_skip_deleted BEFORE INSERT ON harness_late_result
        WHEN EXISTS(SELECT 1 FROM harness_runner_deleted_call
                    WHERE provider=NEW.provider AND call_key=NEW.call_key)
        BEGIN SELECT RAISE(IGNORE); END;
CREATE TABLE IF NOT EXISTS harness_runner_provider_notice_key (session_ref TEXT NOT NULL, provider TEXT NOT NULL, notice_key TEXT NOT NULL CHECK(length(notice_key)>0), PRIMARY KEY(session_ref,provider,notice_key)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_stop_all (session_ref TEXT NOT NULL, request_id TEXT NOT NULL CHECK(length(request_id) BETWEEN 1 AND 128), reply TEXT NOT NULL, stored_at INTEGER NOT NULL, PRIMARY KEY(session_ref,request_id)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_request_answers (session_ref TEXT NOT NULL, route TEXT NOT NULL, request_id TEXT NOT NULL CHECK(length(request_id) BETWEEN 1 AND 128), answer TEXT NOT NULL, restore_epoch TEXT, plan_identity TEXT, stored_at INTEGER NOT NULL, PRIMARY KEY(session_ref,route,request_id)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_run_request_facts (session_ref TEXT PRIMARY KEY NOT NULL, run_id TEXT NOT NULL, first_request_seen INTEGER NOT NULL, final_step INTEGER NOT NULL, stored_at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS harness_runner_report_acks (session_ref TEXT NOT NULL, key TEXT NOT NULL, restore_epoch TEXT, stored_at INTEGER NOT NULL, PRIMARY KEY(session_ref,key)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_step_refusals (session_ref TEXT PRIMARY KEY, run_id TEXT NOT NULL, reason TEXT NOT NULL, stored_at INTEGER NOT NULL) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_deferred_interrupts (session_ref TEXT NOT NULL, run_id TEXT NOT NULL, intent TEXT NOT NULL, PRIMARY KEY(session_ref,run_id)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_restore_calls (session_ref TEXT NOT NULL, message_id TEXT NOT NULL CHECK(length(message_id) BETWEEN 1 AND 512), stored_at INTEGER NOT NULL, PRIMARY KEY(session_ref,message_id)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_fork (fork_id TEXT PRIMARY KEY, session_ref TEXT NOT NULL, child TEXT NOT NULL, record TEXT NOT NULL) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS harness_runner_fork_session ON harness_runner_fork(session_ref);
CREATE INDEX IF NOT EXISTS harness_runner_fork_child ON harness_runner_fork(child);
CREATE TABLE IF NOT EXISTS harness_runner_fork_ask (fork_id TEXT NOT NULL, ask_id TEXT NOT NULL, record TEXT NOT NULL, PRIMARY KEY(fork_id, ask_id)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_fork_callers (session_ref TEXT PRIMARY KEY, callers TEXT NOT NULL) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_scenario_copy (native TEXT PRIMARY KEY, session_ref TEXT NOT NULL UNIQUE, imported_through_seq INTEGER NOT NULL CHECK(imported_through_seq >= 0), copied_at_ms INTEGER NOT NULL, caller_principal TEXT NOT NULL) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_payer_report (
        session_ref TEXT NOT NULL, attempt_id TEXT NOT NULL, arrival INTEGER NOT NULL,
        request_group INTEGER NOT NULL, harness TEXT NOT NULL, session TEXT NOT NULL,
        report TEXT NOT NULL, received_at_ms INTEGER NOT NULL,
        PRIMARY KEY(session_ref, attempt_id)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_payer_awaiting (
        session_ref TEXT NOT NULL, response_id TEXT NOT NULL, step_ref TEXT NOT NULL,
        stored_at_ms INTEGER NOT NULL,
        PRIMARY KEY(session_ref, response_id)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_payer_outbox (
        seq INTEGER PRIMARY KEY, attempt_id TEXT NOT NULL UNIQUE, row TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS harness_runner_signed_floor (session_ref TEXT PRIMARY KEY, through_mid TEXT NOT NULL CHECK(length(through_mid)>0), through_ordinal INTEGER NOT NULL CHECK(through_ordinal>=0), tools_digest TEXT NOT NULL) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_offered_tools (session_ref TEXT PRIMARY KEY, tools TEXT NOT NULL) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_message_numbers (
    session_ref TEXT NOT NULL,
    ordinal INTEGER NOT NULL,
    mid TEXT NOT NULL,
    low INTEGER,
    high INTEGER,
    PRIMARY KEY(session_ref, ordinal)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS runner_compaction_session (
    session_ref TEXT PRIMARY KEY NOT NULL,
    views TEXT NOT NULL,
    outbox TEXT NOT NULL,
    setup TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS runner_part_omission (
    session_ref TEXT NOT NULL,
    mid TEXT NOT NULL,
    part TEXT NOT NULL,
    decision INTEGER NOT NULL CHECK(decision IN (0,1,2)),
    PRIMARY KEY(session_ref,mid,part)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_number_fill (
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
CREATE TABLE IF NOT EXISTS harness_runner_number_unknown (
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
CREATE TABLE IF NOT EXISTS harness_runner_routing_outbox (
        seq INTEGER PRIMARY KEY AUTOINCREMENT,
        event_id TEXT NOT NULL UNIQUE,
        module TEXT NOT NULL,
        kind TEXT NOT NULL,
        params TEXT NOT NULL,
        stored_at_ms INTEGER NOT NULL,
        parked TEXT
    );
CREATE TABLE IF NOT EXISTS harness_runner_agent_stream (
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
CREATE TABLE IF NOT EXISTS harness_runner_agent_stream_id (
        session_ref TEXT NOT NULL,
        record_id TEXT NOT NULL,
        bytes INTEGER NOT NULL,
        digest TEXT NOT NULL,
        put_at INTEGER NOT NULL,
        removed_at INTEGER,
        PRIMARY KEY(session_ref, record_id)
    ) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS runner_history_floor (
    session_ref TEXT PRIMARY KEY NOT NULL,
    history_version INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS runner_part_number (
    session_ref TEXT NOT NULL,
    number INTEGER NOT NULL,
    since_ms INTEGER NOT NULL,
    mid TEXT NOT NULL,
    part TEXT NOT NULL,
    PRIMARY KEY(session_ref, number, since_ms)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS runner_part_number_mid ON runner_part_number(session_ref, mid);
CREATE TABLE IF NOT EXISTS runner_reply_view (
    session_ref TEXT NOT NULL,
    mid TEXT NOT NULL,
    view TEXT NOT NULL,
    PRIMARY KEY(session_ref, mid)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS runner_compaction_progress (
    session_ref TEXT PRIMARY KEY NOT NULL,
    outbox TEXT NOT NULL,
    setup TEXT NOT NULL,
    requests TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS runner_statement_seq (
    session_ref TEXT PRIMARY KEY NOT NULL,
    reserved_through INTEGER NOT NULL
);
INSERT INTO harness_runner_display_rules SELECT 6
WHERE NOT EXISTS (SELECT 1 FROM harness_runner_display_rules);
INSERT INTO harness_runner_media_backfill_totals SELECT 1,0,0,0,0
WHERE NOT EXISTS (SELECT 1 FROM harness_runner_media_backfill_totals);
