-- Preparations: a source chat read, checked and sealed into private staging before the
-- caller creates anything for it. Only metadata is kept here; the sealed snapshot is in
-- the staging folder named by `prepare_id`. A row is never deleted once its id has been
-- returned, so a replayed prepare reply can't bring a discarded or expired id back.
--
-- state: preparing (registered before staging is written), ready (sealed, until
-- expires_at_ms), claimed (an install took ownership as `install_key`) or gone (ended by
-- discard, expiry or an abandoned attempt). `released` marks a claimed preparation whose
-- install has committed or was refused for good, so its staging is no longer needed.
-- `cleaned` records that the staging is removed; a removal that failed is retried no
-- earlier than `retry_at_ms`.
CREATE TABLE thalamus_import_preparation (
    prepare_id TEXT PRIMARY KEY NOT NULL,
    request_key TEXT NOT NULL UNIQUE,
    request_digest TEXT NOT NULL,
    import_id TEXT NOT NULL,
    harness TEXT NOT NULL,
    session TEXT NOT NULL,
    tag_floor INTEGER NOT NULL CHECK (tag_floor >= 0),
    state TEXT NOT NULL CHECK (state IN ('preparing', 'ready', 'claimed', 'gone')),
    ended TEXT CHECK (ended IN ('discarded', 'expired', 'abandoned')),
    released INTEGER NOT NULL DEFAULT 0 CHECK (released IN (0, 1)),
    cleaned INTEGER NOT NULL DEFAULT 0 CHECK (cleaned IN (0, 1)),
    retry_at_ms INTEGER NOT NULL DEFAULT 0,
    expires_at_ms INTEGER,
    image_sha256 TEXT,
    list_sha256 TEXT,
    entries_sha256 TEXT,
    ranges_sha256 TEXT,
    fingerprint TEXT,
    install_key TEXT,
    CHECK (state IN ('preparing', 'gone') OR (expires_at_ms IS NOT NULL
        AND image_sha256 IS NOT NULL AND list_sha256 IS NOT NULL AND entries_sha256 IS NOT NULL
        AND ranges_sha256 IS NOT NULL AND fingerprint IS NOT NULL)),
    CHECK ((state = 'claimed') = (install_key IS NOT NULL)),
    CHECK ((state = 'gone') = (ended IS NOT NULL)),
    CHECK (released = 0 OR state = 'claimed')
) WITHOUT ROWID;

-- At most one preparation of a source is being written or waiting for its install.
CREATE UNIQUE INDEX thalamus_import_preparation_live
    ON thalamus_import_preparation (harness, session) WHERE state IN ('preparing', 'ready');

-- The cleanup pass finds expired, abandoned, released and uncleaned rows without a table
-- scan, oldest retry first.
CREATE INDEX thalamus_import_preparation_due
    ON thalamus_import_preparation (state, cleaned, released, retry_at_ms, expires_at_ms);
