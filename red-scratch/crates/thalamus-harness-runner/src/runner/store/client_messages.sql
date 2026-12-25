CREATE TABLE IF NOT EXISTS harness_runner_client_message (
    session_ref TEXT NOT NULL,
    sender TEXT NOT NULL,
    named_by TEXT NOT NULL,
    id TEXT NOT NULL,
    mid TEXT NOT NULL,
    text_sha256 TEXT,
    PRIMARY KEY (session_ref, sender, named_by, id)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS harness_runner_send_client ON harness_runner_send(session_ref, json_extract(record,'$.client_message_id'))
    WHERE json_extract(record,'$.client_message_id') IS NOT NULL;
CREATE INDEX IF NOT EXISTS harness_runner_closed_part_locator ON harness_runner_closed_part(json_extract(reference,'$.locator'));
CREATE TABLE IF NOT EXISTS harness_runner_live_name (
    session_ref TEXT NOT NULL,
    mid TEXT NOT NULL,
    live_id TEXT NOT NULL,
    PRIMARY KEY (session_ref, mid)
) WITHOUT ROWID;
