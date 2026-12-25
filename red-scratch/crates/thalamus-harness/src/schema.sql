-- Version 1 of thalamus_ledger, generated from a store started by d298bf681.
CREATE TABLE IF NOT EXISTS harness_delivery (
    id TEXT PRIMARY KEY NOT NULL,
    session TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('accepted', 'handed_to_host', 'landed', 'not_sent', 'outcome_unknown')),
    receipt TEXT NOT NULL CHECK (json_extract(receipt, '$.state.state') = state),
    caller_namespace TEXT NOT NULL,
    caller_id TEXT NOT NULL,
    UNIQUE (caller_namespace, caller_id)
);
CREATE TABLE IF NOT EXISTS harness_outbox (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    recipient TEXT NOT NULL,
    receipt TEXT NOT NULL,
    resolution INTEGER NOT NULL CHECK (resolution IN (0, 1)),
    acknowledged INTEGER NOT NULL DEFAULT 0 CHECK (acknowledged IN (0, 1))
);
CREATE TABLE IF NOT EXISTS harness_provider_target (
    provider TEXT NOT NULL,
    session TEXT NOT NULL,
    scope TEXT NOT NULL,
    PRIMARY KEY (provider, session, scope)
);
CREATE TABLE IF NOT EXISTS harness_emulated_steer (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    delivery_id TEXT NOT NULL UNIQUE REFERENCES harness_delivery(id),
    session TEXT NOT NULL,
    host_sequence INTEGER NOT NULL,
    record TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS harness_callback_refusal (sequence INTEGER PRIMARY KEY REFERENCES harness_outbox(sequence), code TEXT NOT NULL, refused_at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS harness_adapter_checkpoint (adapter TEXT NOT NULL, session TEXT NOT NULL, checkpoint TEXT NOT NULL, PRIMARY KEY(adapter, session));
CREATE TRIGGER IF NOT EXISTS harness_forward_only BEFORE UPDATE OF state ON harness_delivery
WHEN NOT (
    (OLD.state = 'accepted' AND NEW.state IN ('handed_to_host', 'not_sent')) OR
    (OLD.state = 'handed_to_host' AND NEW.state IN ('landed', 'not_sent', 'outcome_unknown')) OR
    (OLD.state = 'outcome_unknown' AND NEW.state = 'landed' AND json_extract(NEW.receipt, '$.state.evidence.evidence') = 'host_history') OR
    (OLD.state = 'outcome_unknown' AND NEW.state = 'not_sent' AND json_extract(NEW.receipt, '$.state.reason.reason') = 'host_exited_before_landing')
)
BEGIN SELECT RAISE(ABORT, 'harness_invalid_transition'); END;
CREATE TABLE IF NOT EXISTS harness_agent_session (
    session TEXT PRIMARY KEY NOT NULL,
    record TEXT NOT NULL,
    native_path TEXT,
    baseline BLOB
);
CREATE TABLE IF NOT EXISTS harness_agent_move (
    cut TEXT PRIMARY KEY NOT NULL,
    step TEXT NOT NULL,
    refs TEXT
);
CREATE TABLE IF NOT EXISTS harness_agent_reply (
    cut TEXT NOT NULL,
    op TEXT NOT NULL,
    request TEXT NOT NULL,
    reply TEXT NOT NULL,
    PRIMARY KEY (cut, op)
);
CREATE TABLE IF NOT EXISTS harness_agent_payload (
    cut TEXT NOT NULL,
    ref_kind TEXT NOT NULL,
    ref TEXT NOT NULL,
    payload BLOB NOT NULL,
    PRIMARY KEY (cut, ref_kind, ref)
);
CREATE TABLE IF NOT EXISTS harness_agent_probe (
    cut TEXT NOT NULL,
    ref_kind TEXT NOT NULL,
    ref TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    PRIMARY KEY (cut, ref_kind, ref)
);
CREATE TABLE IF NOT EXISTS harness_agent_fence (
    session TEXT PRIMARY KEY NOT NULL,
    cut TEXT NOT NULL,
    holder TEXT
);
CREATE TABLE IF NOT EXISTS harness_agent_swap (active INTEGER NOT NULL CHECK (active IN (0, 1)));
CREATE TRIGGER IF NOT EXISTS harness_agent_delivery_insert BEFORE INSERT ON harness_delivery
WHEN (SELECT active FROM harness_agent_swap) = 0 AND EXISTS (SELECT 1 FROM harness_agent_fence WHERE session = NEW.session)
BEGIN SELECT RAISE(ABORT, 'harness_session_moving'); END;
CREATE TRIGGER IF NOT EXISTS harness_agent_delivery_update BEFORE UPDATE ON harness_delivery
WHEN (SELECT active FROM harness_agent_swap) = 0 AND EXISTS (SELECT 1 FROM harness_agent_fence WHERE session IN (OLD.session, NEW.session))
BEGIN SELECT RAISE(ABORT, 'harness_session_moving'); END;
CREATE TRIGGER IF NOT EXISTS harness_agent_delivery_delete BEFORE DELETE ON harness_delivery
WHEN (SELECT active FROM harness_agent_swap) = 0 AND EXISTS (SELECT 1 FROM harness_agent_fence WHERE session = OLD.session)
BEGIN SELECT RAISE(ABORT, 'harness_session_moving'); END;
CREATE TRIGGER IF NOT EXISTS harness_agent_steer_insert BEFORE INSERT ON harness_emulated_steer
WHEN (SELECT active FROM harness_agent_swap) = 0 AND EXISTS (SELECT 1 FROM harness_agent_fence WHERE session = NEW.session)
BEGIN SELECT RAISE(ABORT, 'harness_session_moving'); END;
CREATE TRIGGER IF NOT EXISTS harness_agent_steer_update BEFORE UPDATE ON harness_emulated_steer
WHEN (SELECT active FROM harness_agent_swap) = 0 AND EXISTS (SELECT 1 FROM harness_agent_fence WHERE session = OLD.session)
BEGIN SELECT RAISE(ABORT, 'harness_session_moving'); END;
CREATE TRIGGER IF NOT EXISTS harness_agent_steer_delete BEFORE DELETE ON harness_emulated_steer
WHEN (SELECT active FROM harness_agent_swap) = 0 AND EXISTS (SELECT 1 FROM harness_agent_fence WHERE session = OLD.session)
BEGIN SELECT RAISE(ABORT, 'harness_session_moving'); END;
CREATE INDEX IF NOT EXISTS harness_delivery_message ON harness_delivery(json_extract(receipt,'$.host_metadata.message_id'));
CREATE INDEX IF NOT EXISTS harness_delivery_handed ON harness_delivery(state) WHERE state = 'handed_to_host';
CREATE INDEX IF NOT EXISTS harness_delivery_landed_text ON harness_delivery(id) WHERE state = 'landed' AND json_extract(receipt,'$.request.text_sha256') IS NULL AND json_type(receipt,'$.request.text') = 'text' AND receipt -> '$.request.text' <> '""';
CREATE TABLE IF NOT EXISTS harness_late_result (provider TEXT NOT NULL, event_id TEXT NOT NULL, call_key TEXT NOT NULL, entry TEXT NOT NULL, stored_at INTEGER NOT NULL, PRIMARY KEY(provider, event_id));
CREATE INDEX IF NOT EXISTS harness_late_result_call ON harness_late_result(provider, call_key);
CREATE TABLE IF NOT EXISTS harness_late_cursor (provider TEXT PRIMARY KEY, cursor TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS harness_runner_session (session_ref TEXT PRIMARY KEY NOT NULL, record TEXT NOT NULL, updated_at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS harness_runner_send (session_ref TEXT NOT NULL, send_id TEXT NOT NULL, seq INTEGER NOT NULL, record TEXT NOT NULL, PRIMARY KEY(session_ref, send_id));
CREATE TABLE IF NOT EXISTS harness_runner_run (session_ref TEXT NOT NULL, run_id TEXT NOT NULL, seq INTEGER NOT NULL, record TEXT NOT NULL, summary TEXT, PRIMARY KEY(session_ref, run_id));
CREATE TABLE IF NOT EXISTS harness_runner_adopt (session_ref TEXT NOT NULL, send_id TEXT NOT NULL, record TEXT NOT NULL, PRIMARY KEY(session_ref, send_id));
CREATE TABLE IF NOT EXISTS harness_runner_event (session_ref TEXT NOT NULL, wal_seq INTEGER NOT NULL, sub_index INTEGER NOT NULL, event TEXT NOT NULL, PRIMARY KEY(session_ref, wal_seq, sub_index));
CREATE TABLE IF NOT EXISTS harness_runner_tombstone (session_ref TEXT NOT NULL, lineage TEXT NOT NULL, expired_at INTEGER NOT NULL, deleted INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(session_ref, lineage));
CREATE TABLE IF NOT EXISTS harness_runner_system (session_ref TEXT PRIMARY KEY NOT NULL, lineage TEXT NOT NULL, model TEXT NOT NULL, host TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS harness_runner_lineage (
    session_ref TEXT NOT NULL, lineage TEXT NOT NULL,
    entry_count INTEGER NOT NULL DEFAULT 0 CHECK (entry_count >= 0),
    host_count INTEGER NOT NULL DEFAULT 0 CHECK (host_count >= 0 AND host_count <= entry_count),
    last_mid TEXT, last_assistant_ordinal INTEGER, latest_attributed_run TEXT,
    source_epoch TEXT, source_revision TEXT, source_cursor TEXT,
    tagged_through INTEGER, projection_through INTEGER,
    PRIMARY KEY (session_ref, lineage)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_run_summary (
    session_ref TEXT NOT NULL, lineage TEXT NOT NULL, run_id TEXT NOT NULL,
    state TEXT NOT NULL, start_ordinal INTEGER, last_entry_ordinal INTEGER,
    final_assistant_ordinal INTEGER, final_finish TEXT,
    completed_steps INTEGER NOT NULL DEFAULT 0 CHECK (completed_steps >= 0),
    usage TEXT NOT NULL, projection_through INTEGER,
    PRIMARY KEY (session_ref, lineage, run_id)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_crash_edit (
    session_ref TEXT NOT NULL, native_mid TEXT NOT NULL,
    part_key TEXT NOT NULL CHECK (length(part_key) > 0),
    transition_id TEXT NOT NULL, content_digest TEXT, native_position INTEGER,
    PRIMARY KEY (session_ref, native_mid, part_key)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS harness_runner_crash_edit_transition ON harness_runner_crash_edit(session_ref, transition_id);
CREATE TABLE IF NOT EXISTS harness_runner_entry_part (
    session_ref TEXT NOT NULL, lineage TEXT NOT NULL, mid TEXT NOT NULL,
    wire_part INTEGER NOT NULL, native_id TEXT NOT NULL, native_position INTEGER NOT NULL,
    content_digest TEXT NOT NULL,
    PRIMARY KEY(session_ref,lineage,mid,native_id),
    UNIQUE(session_ref,lineage,mid,wire_part)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_transition (
    session_ref TEXT NOT NULL, old_lineage TEXT NOT NULL, new_lineage TEXT NOT NULL,
    prefix_count INTEGER NOT NULL, completed INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY(session_ref,new_lineage)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_landing_intent (
    session_ref TEXT NOT NULL, send_id TEXT NOT NULL, record TEXT NOT NULL,
    PRIMARY KEY(session_ref,send_id)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_entry_fact (
    session_ref TEXT NOT NULL, lineage TEXT NOT NULL,
    ordinal INTEGER NOT NULL CHECK (ordinal >= 0),
    mid TEXT NOT NULL, parts TEXT NOT NULL,
    chars_through INTEGER NOT NULL CHECK (chars_through >= 0),
    model_user INTEGER, marker_user INTEGER, path_entry INTEGER,
    reading INTEGER, overflow INTEGER, turn_user INTEGER,
    facts TEXT NOT NULL,
    PRIMARY KEY (session_ref, lineage, ordinal)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS harness_runner_entry_fact_mid ON harness_runner_entry_fact(session_ref, lineage, mid);
CREATE TABLE IF NOT EXISTS "harness_runner_entry" (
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
CREATE UNIQUE INDEX IF NOT EXISTS harness_runner_entry_mid ON harness_runner_entry(session_ref, lineage, mid);
CREATE INDEX IF NOT EXISTS harness_runner_entry_role ON harness_runner_entry(session_ref, lineage, role, ordinal);
CREATE INDEX IF NOT EXISTS harness_runner_entry_run ON harness_runner_entry(session_ref, lineage, run_id, ordinal);
CREATE INDEX IF NOT EXISTS harness_runner_entry_anchor ON harness_runner_entry(session_ref, lineage, anchor_mid, ordinal);
CREATE INDEX IF NOT EXISTS harness_runner_entry_held ON harness_runner_entry(session_ref, lineage, ordinal) WHERE raw IS NOT NULL;
CREATE TABLE IF NOT EXISTS harness_runner_entry_media (
    session_ref TEXT NOT NULL, lineage TEXT NOT NULL,
    ordinal INTEGER NOT NULL CHECK (ordinal >= 0),
    digest TEXT NOT NULL, parts TEXT NOT NULL, payloads TEXT NOT NULL,
    PRIMARY KEY (session_ref, lineage, ordinal)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_content_source (
    session_ref TEXT PRIMARY KEY NOT NULL,
    harness TEXT NOT NULL,
    locator TEXT NOT NULL
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_window (
    session_ref TEXT NOT NULL, lineage TEXT NOT NULL,
    first_ordinal INTEGER NOT NULL DEFAULT 0 CHECK (first_ordinal >= 0),
    seed_required INTEGER NOT NULL DEFAULT 0 CHECK (seed_required IN (0, 1)),
    cut TEXT, row_count INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (session_ref, lineage)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_message_index (
    session_ref TEXT NOT NULL, mid TEXT NOT NULL,
    ordinal INTEGER NOT NULL CHECK (ordinal >= 0), written_at INTEGER NOT NULL,
    PRIMARY KEY (session_ref, mid)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS harness_runner_message_ordinal ON harness_runner_message_index(session_ref, ordinal);
CREATE TABLE IF NOT EXISTS harness_runner_window_tag (
    session_ref TEXT NOT NULL, lineage TEXT NOT NULL, mid TEXT NOT NULL,
    part_id TEXT NOT NULL, n INTEGER NOT NULL CHECK (n >= 0),
    PRIMARY KEY (session_ref, lineage, mid, part_id)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_window_transport (
    session_ref TEXT PRIMARY KEY,
    seq INTEGER NOT NULL,
    record TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS harness_runner_window_view (
    session_ref TEXT PRIMARY KEY, lineage TEXT NOT NULL,
    seq INTEGER NOT NULL, record TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS harness_runner_live_send ON harness_runner_send(session_ref, json_extract(record,'$.lineage'), seq)
WHERE json_extract(record, '$.state') = 'accepted'
  AND (COALESCE(json_extract(record, '$.delivered.as'), 'pending') = 'pending'
       OR json_extract(record, '$.reconcile_deadline_ms') IS NOT NULL);
CREATE INDEX IF NOT EXISTS harness_runner_live_run ON harness_runner_run(session_ref, json_extract(summary,'$.lineage'), seq)
WHERE json_extract(summary, '$.state') IN ('active', 'pending');
CREATE INDEX IF NOT EXISTS harness_runner_send_order ON harness_runner_send(session_ref, seq);
CREATE INDEX IF NOT EXISTS harness_runner_run_order ON harness_runner_run(session_ref, seq);
CREATE INDEX IF NOT EXISTS harness_runner_entry_origin_order ON harness_runner_entry(session_ref, lineage, origin, ordinal);
CREATE INDEX IF NOT EXISTS harness_runner_unowned_mid ON harness_runner_entry(session_ref, lineage, mid) WHERE run_id IS NULL;
CREATE INDEX IF NOT EXISTS harness_runner_unowned_parent ON harness_runner_entry(session_ref, lineage, parent_mid) WHERE run_id IS NULL;
CREATE INDEX IF NOT EXISTS harness_runner_landing_mid ON harness_runner_send(session_ref, json_extract(record,'$.ordered.tool_result.mid'))
WHERE json_extract(record,'$.ordered.tool_result') IS NOT NULL;
CREATE INDEX IF NOT EXISTS harness_runner_send_proof ON harness_runner_send(session_ref, json_extract(record,'$.ordered.proof_id'))
WHERE json_extract(record,'$.ordered.proof_id') IS NOT NULL;
CREATE TABLE IF NOT EXISTS harness_runner_mid_owner (
    session_ref TEXT NOT NULL, mid TEXT NOT NULL,
    run_id TEXT NOT NULL, delivered_as TEXT,
    PRIMARY KEY(session_ref, mid)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_call (
    session_ref TEXT NOT NULL, run_id TEXT NOT NULL, slot INTEGER NOT NULL,
    native_mid TEXT NOT NULL, position INTEGER NOT NULL,
    tool_call_id TEXT NOT NULL, outcome TEXT NOT NULL, record TEXT NOT NULL,
    PRIMARY KEY(session_ref, run_id, slot),
    UNIQUE(session_ref, run_id, native_mid, position)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS harness_runner_call_identity ON harness_runner_call(session_ref, run_id, tool_call_id, position);
CREATE INDEX IF NOT EXISTS harness_runner_call_live ON harness_runner_call(session_ref, run_id)
WHERE outcome IN ('pending','indeterminate');
CREATE TABLE IF NOT EXISTS harness_runner_native_pending (
    session_ref TEXT NOT NULL, mid TEXT NOT NULL,
    PRIMARY KEY(session_ref, mid)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_live_call (
    session_ref TEXT NOT NULL, run_id TEXT NOT NULL,
    native_mid TEXT NOT NULL, position INTEGER NOT NULL,
    tool_call_id TEXT NOT NULL, record TEXT NOT NULL,
    PRIMARY KEY(session_ref, native_mid, position)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_run_steer (
    session_ref TEXT NOT NULL, run_id TEXT NOT NULL, seq INTEGER NOT NULL, send_id TEXT NOT NULL,
    PRIMARY KEY(session_ref, run_id, send_id)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS harness_runner_run_steer_order ON harness_runner_run_steer(session_ref, run_id, seq);
CREATE TABLE IF NOT EXISTS harness_runner_call_cursor (
    session_ref TEXT NOT NULL, run_id TEXT NOT NULL, cursor TEXT NOT NULL, offset INTEGER NOT NULL,
    PRIMARY KEY(session_ref, run_id, cursor)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_resync (session_ref TEXT PRIMARY KEY, record TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS harness_runner_retired_source (session_ref TEXT NOT NULL, mid TEXT NOT NULL, PRIMARY KEY(session_ref,mid)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS harness_runner_cut_marker ON harness_runner_window(session_ref,json_extract(cut,'$.mid'));
CREATE INDEX IF NOT EXISTS harness_runner_send_delivery ON harness_runner_send(session_ref,json_extract(record,'$.delivery_id'));
INSERT INTO harness_agent_swap SELECT 0
WHERE NOT EXISTS (SELECT 1 FROM harness_agent_swap);
