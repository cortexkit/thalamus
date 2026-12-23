CREATE TABLE IF NOT EXISTS harness_runner_closed_part (
    part TEXT PRIMARY KEY,
    first INTEGER NOT NULL,
    tag_before INTEGER NOT NULL,
    reference TEXT,
    damaged TEXT,
    changed_at INTEGER NOT NULL,
    collect_at INTEGER
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS harness_runner_closed_part_collect ON harness_runner_closed_part(collect_at)
    WHERE collect_at IS NOT NULL;
CREATE TABLE IF NOT EXISTS harness_runner_closed_session (
    session_ref TEXT PRIMARY KEY,
    part TEXT NOT NULL,
    first INTEGER NOT NULL,
    last INTEGER,
    undo_floor INTEGER NOT NULL,
    earlier TEXT NOT NULL,
    given TEXT
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS harness_runner_closed_session_part ON harness_runner_closed_session(part);
CREATE TABLE IF NOT EXISTS harness_runner_sealed_move (
    cut_id TEXT PRIMARY KEY,
    move_id TEXT NOT NULL,
    source TEXT NOT NULL UNIQUE,
    frozen TEXT,
    left_at INTEGER
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS harness_runner_sealed_move_id ON harness_runner_sealed_move(move_id);
CREATE TABLE IF NOT EXISTS harness_runner_sealed_package (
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
CREATE INDEX IF NOT EXISTS harness_runner_sealed_package_cut ON harness_runner_sealed_package(cut_id);
CREATE TABLE IF NOT EXISTS harness_runner_sealed_reply (
    route TEXT NOT NULL,
    request_key TEXT NOT NULL,
    request TEXT NOT NULL,
    reply TEXT NOT NULL,
    answered_at INTEGER NOT NULL,
    PRIMARY KEY (route, request_key)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_moved_message (
    session_ref TEXT NOT NULL,
    mid TEXT NOT NULL,
    written_at INTEGER NOT NULL,
    sender TEXT,
    send_id TEXT,
    client_message_id TEXT,
    beside TEXT,
    PRIMARY KEY (session_ref, mid)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS harness_runner_moved_message_send ON harness_runner_moved_message(session_ref, sender, send_id) WHERE send_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS harness_runner_moved_message_client ON harness_runner_moved_message(session_ref, sender, client_message_id) WHERE client_message_id IS NOT NULL;
