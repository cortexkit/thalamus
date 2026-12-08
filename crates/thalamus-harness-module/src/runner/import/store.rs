use cortexkit_store::Migration;
use rusqlite::{params, Connection};

pub(crate) const MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: "
CREATE TABLE thalamus_import_receipt (
    op TEXT NOT NULL,
    request_key TEXT NOT NULL,
    request_digest TEXT NOT NULL,
    reply TEXT NOT NULL,
    PRIMARY KEY (op, request_key)
) WITHOUT ROWID;

CREATE TABLE thalamus_import_claim (
    harness TEXT NOT NULL,
    session TEXT NOT NULL,
    request_key TEXT NOT NULL UNIQUE,
    request_digest TEXT NOT NULL,
    session_ref_new TEXT NOT NULL,
    phase TEXT NOT NULL CHECK (phase IN ('claimed', 'prepared', 'installed')),
    image_sha256 TEXT,
    list_sha256 TEXT,
    entries_sha256 TEXT,
    ranges_sha256 TEXT,
    fingerprint TEXT,
    CHECK (phase = 'claimed' OR (image_sha256 IS NOT NULL AND list_sha256 IS NOT NULL
        AND entries_sha256 IS NOT NULL AND ranges_sha256 IS NOT NULL AND fingerprint IS NOT NULL)),
    PRIMARY KEY (harness, session)
) WITHOUT ROWID;

CREATE TABLE thalamus_import_installed (
    session_ref_new TEXT PRIMARY KEY NOT NULL,
    harness TEXT NOT NULL,
    session TEXT NOT NULL,
    native_session TEXT NOT NULL,
    folder TEXT NOT NULL,
    list_id TEXT NOT NULL UNIQUE,
    list_path TEXT NOT NULL,
    entries_path TEXT NOT NULL,
    bytes INTEGER NOT NULL CHECK (bytes >= 0),
    sha256 TEXT NOT NULL,
    tag_floor INTEGER NOT NULL CHECK (tag_floor >= 0),
    tag_highest INTEGER CHECK (tag_highest > tag_floor),
    installed_at_ms INTEGER NOT NULL,
    view_receipt TEXT,
    UNIQUE (harness, session)
) WITHOUT ROWID;

CREATE TABLE thalamus_import_range (
    session_ref_new TEXT NOT NULL REFERENCES thalamus_import_installed(session_ref_new) ON DELETE CASCADE,
    mid TEXT NOT NULL,
    low INTEGER NOT NULL CHECK (low > 0),
    high INTEGER NOT NULL CHECK (high >= low),
    PRIMARY KEY (session_ref_new, mid)
) WITHOUT ROWID;
",
}];

pub(super) fn key_conflicts(
    conn: &Connection,
    op: &str,
    key: &str,
    digest: &str,
) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS (
            SELECT 1 FROM thalamus_import_receipt
            WHERE op = ?1 AND request_key = ?2 AND request_digest <> ?3
            UNION ALL
            SELECT 1 FROM thalamus_import_claim
            WHERE ?1 = 'import.install' AND request_key = ?2 AND request_digest <> ?3
        )",
        params![op, key, digest],
        |row| row.get(0),
    )
}

#[test]
fn import_store_claim_source_and_key_are_independently_unique() {
    let conn = Connection::open_in_memory().unwrap();
    conn.execute_batch(MIGRATIONS[0].statements).unwrap();
    let claim = |harness: &str, session: &str, key: &str| {
        conn.execute(
            "INSERT INTO thalamus_import_claim
             (harness, session, request_key, request_digest, session_ref_new, phase)
             VALUES (?1, ?2, ?3, 'digest', 'destination', 'claimed')",
            params![harness, session, key],
        )
    };
    assert_eq!(claim("pi", "id", "key").unwrap(), 1);
    assert!(claim("pi", "id", "other-key").is_err());
    assert!(claim("opencode2", "id", "key").is_err());
    assert_eq!(claim("opencode2", "id", "other-key").unwrap(), 1);
    assert!(conn
        .execute("UPDATE thalamus_import_claim SET phase = 'prepared'", [])
        .is_err());
    assert_eq!(
        conn.execute(
            "UPDATE thalamus_import_claim SET phase = 'prepared', image_sha256 = 'image',
             list_sha256 = 'list', entries_sha256 = 'entries', ranges_sha256 = 'ranges',
             fingerprint = '{}' WHERE harness = 'pi'",
            [],
        )
        .unwrap(),
        1
    );
}
