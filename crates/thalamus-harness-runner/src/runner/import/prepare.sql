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

CREATE INDEX thalamus_import_preparation_install_key
    ON thalamus_import_preparation (install_key) WHERE install_key IS NOT NULL;

-- Direct installs use a bare digest for staging. The install adds this row in the
-- same transaction as its definitive reply and keeps it until staging is gone.
-- A refusal has no installed claim, so refusal_key names the original install receipt.
CREATE TABLE thalamus_import_pending_cleanup (
    digest TEXT PRIMARY KEY NOT NULL,
    harness TEXT NOT NULL,
    session TEXT NOT NULL,
    retry_at_ms INTEGER NOT NULL,
    refusal_key TEXT
) WITHOUT ROWID;

CREATE INDEX thalamus_import_pending_cleanup_due
    ON thalamus_import_pending_cleanup (retry_at_ms, digest);

-- Earlier builds could commit an install without removing its staging. Only a
-- successful receipt for the installed claim can name one of those snapshots.
INSERT INTO thalamus_import_pending_cleanup (digest, harness, session, retry_at_ms)
SELECT c.request_digest, c.harness, c.session, i.installed_at_ms
FROM thalamus_import_claim c
JOIN thalamus_import_receipt r ON r.op='import.install' AND r.request_key=c.request_key
    AND r.request_digest=c.request_digest
JOIN thalamus_import_installed i ON i.session_ref_new=c.session_ref_new
    AND i.harness=c.harness AND i.session=c.session AND i.list_id='imp_' || c.request_digest
WHERE c.phase='installed'
    AND length(CAST(c.request_digest AS BLOB))=64
    AND c.request_digest NOT GLOB '*[^0-9a-f]*'
    AND CASE WHEN json_valid(r.reply) THEN
        json_type(r.reply, '$.Err') IS NULL
        AND json_extract(r.reply, '$.Ok.installed.session_ref_new')=c.session_ref_new
        AND json_extract(r.reply, '$.Ok.installed.harness')=c.harness
        AND json_extract(r.reply, '$.Ok.installed.native_session')=c.session
        AND json_extract(r.reply, '$.Ok.installed.list.id')=i.list_id
    END;
