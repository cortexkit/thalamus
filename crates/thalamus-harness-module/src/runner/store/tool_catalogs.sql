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
