use cortexkit_store::Migration;
use rusqlite::{params, Connection, OptionalExtension};
use std::collections::BTreeMap;

use crate::{runner::store::message_numbers::Numbers, sqlite_integer::sql_i64};

pub const MIGRATIONS: &[Migration] = &[Migration {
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
    low INTEGER,
    high INTEGER,
    CHECK ((low IS NULL AND high IS NULL) OR
           (low IS NOT NULL AND high IS NOT NULL AND low > 0 AND high >= low)),
    PRIMARY KEY (session_ref_new, mid)
) WITHOUT ROWID;
",
}];

/// Preparations live in their own chain, so a build without them can still open and
/// write the store; it ignores the table and the receipts of `import.prepare`.
pub const PREPARE_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("prepare.sql"),
}];

pub const DELETION_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("deletion.sql"),
}];

pub(super) fn deletions(conn: &Connection, harness: &str, session: &str) -> rusqlite::Result<u64> {
    Ok(conn
        .query_row(
            "SELECT deletions FROM thalamus_import_deletion WHERE harness=?1 AND session=?2",
            params![harness, session],
            |row| crate::sqlite_integer::read_u64(row, 0),
        )
        .optional()?
        .unwrap_or(0))
}

/// A retired route known to the runner, but no longer held by a live session, an import,
/// or a move. An older build may have erased its installed row without keeping a count.
pub(super) fn spent_destination(conn: &Connection, reference: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT NOT EXISTS (
            SELECT 1 FROM thalamus_import_installed WHERE session_ref_new=?1
            UNION ALL SELECT 1 FROM thalamus_import_claim WHERE session_ref_new=?1
            UNION ALL SELECT 1 FROM harness_runner_pending_import WHERE session_ref=?1
            UNION ALL SELECT 1 FROM runner_move_receive WHERE session_ref=?1
            UNION ALL SELECT 1 FROM runner_move_freeze WHERE session_ref=?1
            UNION ALL SELECT 1 FROM harness_runner_session WHERE session_ref=?1
                AND json_extract(record,'$.expired_at') IS NULL
         ) AND EXISTS (
            SELECT 1 FROM harness_runner_tombstone WHERE session_ref=?1 AND deleted<>0
            UNION ALL SELECT 1 FROM harness_runner_session WHERE session_ref=?1
                AND json_extract(record,'$.expired_at') IS NOT NULL
            UNION ALL SELECT 1 FROM runner_retention WHERE session=?1 AND retired=1
         )",
        [reference],
        |row| row.get(0),
    )
}

pub(super) fn remember_deletions(
    conn: &Connection,
    harness: &str,
    session: &str,
    deletions: u64,
) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO thalamus_import_deletion (harness, session, deletions) VALUES (?1,?2,?3)
         ON CONFLICT (harness, session) DO UPDATE SET deletions=excluded.deletions",
        params![harness, session, sql_i64(deletions)?],
    )?;
    Ok(())
}

/// A pending release and an expired runner session both mean that the installed claim
/// is no longer live, even if it is still needed to finish deleting the import.
pub(super) const DELETED: &str = "(d.session_ref_new IS NOT NULL
    OR json_extract(s.record,'$.expired_at') IS NOT NULL)";

pub(super) fn source_deleted(
    conn: &Connection,
    harness: &str,
    session: &str,
) -> rusqlite::Result<bool> {
    conn.query_row(
        &format!(
            "SELECT EXISTS(
            SELECT 1 FROM thalamus_import_installed i
            LEFT JOIN harness_runner_session s ON s.session_ref=i.session_ref_new
            LEFT JOIN thalamus_import_pending_release d USING (session_ref_new)
            WHERE i.harness=?1 AND i.session=?2 AND {DELETED})"
        ),
        params![harness, session],
        |row| row.get(0),
    )
}

pub fn admitted_refs(conn: &Connection) -> rusqlite::Result<Vec<String>> {
    let mut statement = conn.prepare(
        "SELECT i.session_ref_new FROM thalamus_import_installed i
         JOIN harness_runner_session s ON s.session_ref=i.session_ref_new",
    )?;
    let refs = statement.query_map([], |row| row.get(0))?.collect();
    refs
}

pub(in crate::runner) fn installed_refs(conn: &Connection) -> rusqlite::Result<Vec<String>> {
    let mut statement = conn.prepare("SELECT session_ref_new FROM thalamus_import_installed")?;
    let refs = statement.query_map([], |row| row.get(0))?.collect();
    refs
}

pub fn tag_floor(conn: &Connection, reference: &str) -> rusqlite::Result<Option<u64>> {
    conn.query_row(
        "SELECT tag_floor FROM thalamus_import_installed WHERE session_ref_new=?1
         AND EXISTS (SELECT 1 FROM harness_runner_session WHERE session_ref=?1)",
        [reference],
        |row| crate::sqlite_integer::read_u64(row, 0),
    )
    .optional()
}

pub(crate) fn ranges(
    conn: &Connection,
    reference: &str,
) -> rusqlite::Result<BTreeMap<String, Numbers>> {
    let mut statement =
        conn.prepare("SELECT mid,low,high FROM thalamus_import_range WHERE session_ref_new=?1")?;
    let rows = statement.query_map([reference], |row| Ok((row.get(0)?, read_range(row, 1)?)))?;
    rows.collect()
}

pub(in crate::runner) fn fill_ranges(
    conn: &Connection,
    reference: &str,
    lineage: &str,
    from: u64,
    through: u64,
) -> rusqlite::Result<BTreeMap<String, Numbers>> {
    let mut statement = conn.prepare_cached(
        "SELECT r.mid,r.low,r.high FROM harness_runner_entry e
         JOIN thalamus_import_range r ON r.session_ref_new=e.session_ref AND r.mid=e.mid
         WHERE e.session_ref=?1 AND e.lineage=?2 AND e.ordinal BETWEEN ?3 AND ?4",
    )?;
    let rows = statement.query_map(
        params![reference, lineage, sql_i64(from)?, sql_i64(through)?],
        |row| Ok((row.get(0)?, read_range(row, 1)?)),
    )?;
    rows.collect()
}

pub(crate) fn range(
    conn: &Connection,
    reference: &str,
    mid: &str,
) -> rusqlite::Result<Option<Numbers>> {
    #[cfg(any(test, feature = "test-seams"))]
    RANGE_LOOKUPS.set(RANGE_LOOKUPS.get() + 1);
    conn.prepare_cached(
        "SELECT low,high FROM thalamus_import_range WHERE session_ref_new=?1 AND mid=?2",
    )?
    .query_row(params![reference, mid], |row| read_range(row, 0))
    .optional()
}

#[cfg(any(test, feature = "test-seams"))]
thread_local! {
    pub(crate) static RANGE_LOOKUPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn read_range(row: &rusqlite::Row<'_>, column: usize) -> rusqlite::Result<Option<(u64, u64)>> {
    use crate::sqlite_integer::read_optional_u64;
    Ok(read_optional_u64(row, column)?.zip(read_optional_u64(row, column + 1)?))
}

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
            UNION ALL
            SELECT 1 FROM thalamus_import_preparation
            WHERE ?1 = 'import.prepare' AND request_key = ?2 AND request_digest <> ?3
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

#[test]
fn import_store_counts_deletions_by_an_older_writer() {
    let conn = Connection::open_in_memory().unwrap();
    conn.execute_batch(MIGRATIONS[0].statements).unwrap();
    conn.execute_batch(DELETION_MIGRATIONS[0].statements)
        .unwrap();
    for (number, reference) in [(1, "first"), (2, "second")] {
        conn.execute(
            "INSERT INTO thalamus_import_installed
             (session_ref_new, harness, session, native_session, folder, list_id,
              list_path, entries_path, bytes, sha256, tag_floor, installed_at_ms)
             VALUES (?1,'pi','source','native','/work','imp_x','/list','/entries',4,'sha',0,1234)",
            [reference],
        )
        .unwrap();
        for _ in 0..2 {
            conn.execute(
                "DELETE FROM thalamus_import_installed WHERE session_ref_new=?1",
                [reference],
            )
            .unwrap();
            assert_eq!(deletions(&conn, "pi", "source").unwrap(), number);
        }
    }
    assert_eq!(deletions(&conn, "opencode2", "source").unwrap(), 0);
}

#[test]
fn import_store_skips_only_unclaimed_deleted_destinations() {
    let conn = Connection::open_in_memory().unwrap();
    conn.execute_batch(MIGRATIONS[0].statements).unwrap();
    conn.execute_batch(DELETION_MIGRATIONS[0].statements)
        .unwrap();
    conn.execute_batch(
        "CREATE TABLE harness_runner_session (session_ref TEXT PRIMARY KEY, record TEXT);
         CREATE TABLE harness_runner_pending_import (session_ref TEXT PRIMARY KEY);
         CREATE TABLE runner_move_receive (session_ref TEXT PRIMARY KEY);
         CREATE TABLE runner_move_freeze (session_ref TEXT PRIMARY KEY);
         CREATE TABLE harness_runner_tombstone (session_ref TEXT PRIMARY KEY, deleted INTEGER);
         CREATE TABLE runner_retention (session TEXT PRIMARY KEY, retired INTEGER);
         INSERT INTO harness_runner_tombstone VALUES ('known-dead',1),('not-deleted',0),('held',1),('claimed',1);
         INSERT INTO runner_move_freeze VALUES ('held');
         INSERT INTO thalamus_import_claim (harness, session, request_key, request_digest, session_ref_new, phase)
             VALUES ('pi','source','key','digest','claimed','claimed');
         INSERT INTO harness_runner_session VALUES ('expired','{\"expired_at\":456}');
         INSERT INTO runner_retention VALUES ('fenced',1);",
    ).unwrap();
    for reference in ["known-dead", "expired", "fenced"] {
        assert!(spent_destination(&conn, reference).unwrap(), "{reference}");
    }
    for reference in ["not-deleted", "held", "claimed", "unknown"] {
        assert!(!spent_destination(&conn, reference).unwrap(), "{reference}");
    }
}
