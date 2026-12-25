CREATE TABLE IF NOT EXISTS harness_runner_journal_position (
    stream TEXT NOT NULL,
    session_ref TEXT NOT NULL,
    stream_end INTEGER NOT NULL,
    positions TEXT NOT NULL,
    PRIMARY KEY(stream, session_ref)
) WITHOUT ROWID;
