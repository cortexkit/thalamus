-- This separate namespace lets older runner binaries open the store without learning
-- a newer version of the runner record schema.
-- Older builds still refuse startup if this store contains runner sessions whose
-- entries were pruned below a cut: their catalog invariant requires the prefix.
-- Deployment must check semantic rollback compatibility as well as schema versions.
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
