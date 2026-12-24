CREATE TABLE IF NOT EXISTS harness_runner_step_picture (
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
CREATE INDEX IF NOT EXISTS harness_runner_step_picture_bytes ON harness_runner_step_picture(session_ref, sha256);
