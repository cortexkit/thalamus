-- Provenance of a chat fetched onto this computer; a copied store cannot use it here.
CREATE TABLE harness_runner_fetched (
    session_ref TEXT PRIMARY KEY NOT NULL,
    harness TEXT NOT NULL,
    place TEXT NOT NULL,
    native TEXT NOT NULL,
    fetched_at_ms INTEGER NOT NULL
) WITHOUT ROWID;
