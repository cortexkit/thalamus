-- Messages the OpenCode thin shim has ingested for runner-managed sessions, in
-- arrival order, with the plugin's digest of each. `seq` orders a session's
-- history; `mid` is OpenCode's message id, unique within the session.
CREATE TABLE harness_shim_message (
    session TEXT NOT NULL,
    seq INTEGER NOT NULL,
    mid TEXT NOT NULL,
    digest TEXT NOT NULL,
    body TEXT NOT NULL,
    PRIMARY KEY (session, seq),
    UNIQUE (session, mid)
);

-- The newest ingested message per session. It is written in the same
-- transaction as the messages it names, so it never points past durable rows.
CREATE TABLE harness_shim_cursor (
    session TEXT PRIMARY KEY,
    last_seq INTEGER NOT NULL,
    last_mid TEXT NOT NULL,
    last_digest TEXT NOT NULL
);
