-- This separate namespace lets older runner binaries open the store without learning
-- a newer version of the runner record schema.
-- Older builds still refuse startup if this store contains runner sessions whose
-- entries were pruned below a cut: their catalog invariant requires the prefix.
-- Deployment must check semantic rollback compatibility as well as schema versions.
-- Externalized cursor maps and new content tables also need that deployment check:
-- older binaries can break continuations or retain live arguments after expiry
-- even when the transcript is unpruned.
CREATE TABLE harness_runner_window (
    session_ref TEXT NOT NULL, lineage TEXT NOT NULL,
    first_ordinal INTEGER NOT NULL DEFAULT 0 CHECK (first_ordinal >= 0),
    seed_required INTEGER NOT NULL DEFAULT 0 CHECK (seed_required IN (0, 1)),
    cut TEXT,
    PRIMARY KEY (session_ref, lineage)
) WITHOUT ROWID;

-- No transcript content belongs in this lifetime message identity index.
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

-- Completed runs and sends remain available to explicit readers, but are never
-- scanned by the live reconciler.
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

-- Calls and opaque paging state do not belong in the record rewritten for each
-- model step. A slot remains stable when a running call gains its result.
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

INSERT INTO harness_runner_call
SELECT r.session_ref, r.run_id, CAST(c.key AS INTEGER),
       COALESCE((SELECT e.mid FROM harness_runner_entry e
                 WHERE e.session_ref=r.session_ref AND e.lineage=json_extract(r.record,'$.lineage')
                   AND e.ordinal=json_extract(c.value,'$.ordinal')),
                'legacy:' || r.run_id || ':' || c.key),
       COALESCE(json_extract(c.value,'$.position'),0),
       COALESCE(json_extract(c.value,'$.tool_call_id'),''),
       json_extract(c.value,'$.outcome'), c.value
FROM harness_runner_run r, json_each(r.record,'$.calls') c;
INSERT INTO harness_runner_run_steer
SELECT r.session_ref,r.run_id,CAST(s.key AS INTEGER),s.value
FROM harness_runner_run r,json_each(r.record,'$.steers') s;
INSERT INTO harness_runner_call_cursor
SELECT r.session_ref,r.run_id,c.key,c.value
FROM harness_runner_run r,json_each(r.record,'$.call_cursors') c;
UPDATE harness_runner_run
SET record=json_set(json_remove(record,'$.calls','$.call_cursors','$.steers'),'$.calls_external',json('true')),
    summary=json_remove(summary,'$.steers');

INSERT OR IGNORE INTO harness_runner_mid_owner
SELECT e.session_ref,e.mid,e.run_id,e.delivered_as
FROM harness_runner_entry e JOIN harness_runner_session s USING(session_ref)
WHERE e.lineage=json_extract(s.record,'$.lineage') AND e.run_id IS NOT NULL;
INSERT OR IGNORE INTO harness_runner_mid_owner
SELECT session_ref,json_extract(record,'$.start_message'),run_id,NULL
FROM harness_runner_run WHERE json_extract(record,'$.start_message') IS NOT NULL;
INSERT OR IGNORE INTO harness_runner_mid_owner
SELECT session_ref,json_extract(record,'$.delivered.ref'),json_extract(record,'$.run_id'),
       CASE WHEN json_extract(record,'$.ordered.landed_as') IS NOT NULL
            THEN json_object('mode',json_extract(record,'$.ordered.landed_as')) END
FROM harness_runner_send
WHERE json_extract(record,'$.delivery') IN ('queue','steer','interrupt')
  AND json_extract(record,'$.delivered.ref') IS NOT NULL;
