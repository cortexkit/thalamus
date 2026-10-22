//! The scan cache in its own file: crash boundaries between the two files, the
//! cases where the cache is discarded, and the one-time move out of the store.
use super::*;
use crate::opencode_rows::scan_file::{self, crash_at};

fn tag(f: &Fixture) -> Option<String> {
    f.store
        .with_conn(|c| {
            c.query_row(
                "SELECT cut_id FROM scan.oc_rows_hash_cut WHERE ref=?1",
                [&f.reference],
                |r| r.get(0),
            )
            .optional()
        })
        .unwrap()
}

fn count(store: &SqliteStore, sql: &str) -> i64 {
    store
        .with_conn(|c| c.query_row(sql, [], |r| r.get(0)))
        .unwrap()
}

fn scan_path(f: &Fixture) -> PathBuf {
    f.directory.path().join(scan_file::FILE_NAME)
}

/// Close the store connection's hold on `scan.db`, as a stopped module would, so
/// the file can be replaced underneath it.
fn detach(store: &SqliteStore) {
    store
        .with_conn(|c| {
            c.execute_batch("PRAGMA scan.wal_checkpoint(TRUNCATE); DETACH DATABASE scan;")
        })
        .unwrap();
}

fn refuses(result: Result<Prepared>) {
    let error = result.expect_err("a stream without a baseline was prepared");
    assert!(
        error.to_string().contains("backup_baseline_missing"),
        "{error}"
    );
}

/// A store commit whose cache commit never ran is finished when the engine
/// opens again, from the preparation's hash list the store still holds. The
/// next cut then sends nothing again and still finds a deletion.
#[test]
fn commit_interrupted_after_the_store_is_finished_on_reopen() {
    let f = Fixture::new();
    let first = f.export();
    crash_at("commit_store_committed");
    let error = f.engine.commit(&first.token).unwrap_err();
    assert!(error.to_string().contains("simulated crash"), "{error}");
    assert_eq!(
        f.engine.index(&f.reference).unwrap().unwrap().cut_id,
        first.cut.cut_id
    );
    assert_eq!(tag(&f), None, "the cache ran ahead of the crash");
    let engine = f.reopen();
    assert_eq!(tag(&f).as_deref(), Some(first.cut.cut_id.as_str()));
    assert_eq!(count(&f.store, "SELECT COUNT(*) FROM oc_rows_pending"), 0);
    let next = engine
        .prepare(&f.reference, &f.directory.path().join("next.rows"))
        .unwrap();
    assert!(records(&next.segment).is_empty(), "rows were sent twice");
    engine.commit(&next.token).unwrap();
    f.database()
        .execute("DELETE FROM part WHERE id='part_a'", [])
        .unwrap();
    assert_eq!(
        records(&f.export().segment),
        vec![Record::Deleted {
            table: "part".into(),
            key: "part_a".into(),
            deleted: true
        }]
    );
}

/// A crash after both files committed leaves only the store's copy of the hash
/// list, which the next open drops.
#[test]
fn commit_interrupted_after_the_cache_drops_the_store_copy_on_reopen() {
    let f = Fixture::new();
    let first = f.export();
    crash_at("commit_scan_committed");
    f.engine.commit(&first.token).unwrap_err();
    assert_eq!(tag(&f).as_deref(), Some(first.cut.cut_id.as_str()));
    assert!(count(&f.store, "SELECT COUNT(*) FROM oc_rows_pending") > 0);
    let _engine = f.reopen();
    assert_eq!(count(&f.store, "SELECT COUNT(*) FROM oc_rows_pending"), 0);
    assert!(records(&f.export().segment).is_empty());
}

/// A receiver whose store recorded the cut but whose cache did not refuses to
/// prepare from it, and retrying the confirmation writes only the hashes.
#[test]
fn staged_commit_interrupted_after_the_store_is_finished_by_retry() {
    let source = Fixture::new();
    let receiver = Fixture::new();
    let first = source.export();
    let staged = receiver.engine.stage(&first.segment, None).unwrap();
    crash_at("staged_store_committed");
    receiver.engine.commit_staged(&staged).unwrap_err();
    assert_eq!(
        receiver
            .engine
            .index(&receiver.reference)
            .unwrap()
            .unwrap()
            .cut_id,
        first.cut.cut_id
    );
    refuses(receiver.engine.prepare(
        &receiver.reference,
        &receiver.directory.path().join("refused.rows"),
    ));
    receiver.engine.commit_staged(&staged).unwrap();
    assert_eq!(tag(&receiver).as_deref(), Some(first.cut.cut_id.as_str()));
    assert!(records(&receiver.export().segment).is_empty());
}

/// A scrub means the store was rewound, so a cache written before it may name
/// cuts the store no longer has: it is discarded, and a stream with a committed
/// cut refuses instead of resending every row.
#[test]
fn scrub_discards_the_cache_and_streams_refuse() {
    let f = Fixture::new();
    let first = f.export();
    f.engine.commit(&first.token).unwrap();
    f.store
        .migrate(
            thalamus_high_water::NAMESPACE,
            thalamus_high_water::MIGRATIONS,
        )
        .unwrap();
    // Reopening with no scrub recorded keeps the cache.
    let _same = f.reopen();
    assert_eq!(tag(&f).as_deref(), Some(first.cut.cut_id.as_str()));
    f.store
        .with_conn(|c| {
            c.execute(
                "INSERT INTO high_water_scrub (generation, at_ms, reason, detail) VALUES (7, 0, 'test', '{}')",
                [],
            )
        })
        .unwrap();
    let engine = f.reopen();
    assert_eq!(tag(&f), None, "a cache older than the scrub was kept");
    assert_eq!(count(&f.store, "SELECT COUNT(*) FROM scan.oc_rows_hash"), 0);
    refuses(engine.prepare(&f.reference, &f.directory.path().join("refused.rows")));
    assert_eq!(
        f.engine.index(&f.reference).unwrap().unwrap().cut_id,
        first.cut.cut_id
    );
}

/// A cache file written for another store is never read.
#[test]
fn foreign_scan_file_is_discarded() {
    let f = Fixture::new();
    let other = Fixture::new();
    for fixture in [&f, &other] {
        let first = fixture.export();
        fixture.engine.commit(&first.token).unwrap();
    }
    detach(&f.store);
    detach(&other.store);
    std::fs::copy(scan_path(&other), scan_path(&f)).unwrap();
    // Both fixtures name the same OpenCode session, so the foreign file even
    // holds hashes for this reference; only the store marker tells them apart.
    let engine = f.reopen();
    assert_eq!(tag(&f), None, "a foreign cache was trusted");
    refuses(engine.prepare(&f.reference, &f.directory.path().join("refused.rows")));
}

/// A missing or unreadable cache file is replaced by an empty one.
#[test]
fn missing_or_unreadable_scan_file_is_discarded() {
    let f = Fixture::new();
    let first = f.export();
    f.engine.commit(&first.token).unwrap();
    detach(&f.store);
    std::fs::remove_file(scan_path(&f)).unwrap();
    let engine = f.reopen();
    assert_eq!(tag(&f), None);
    refuses(engine.prepare(&f.reference, &f.directory.path().join("missing.rows")));
    detach(&f.store);
    std::fs::write(scan_path(&f), vec![0x5a; 8192]).unwrap();
    let engine = f.reopen();
    assert_eq!(tag(&f), None);
    refuses(engine.prepare(&f.reference, &f.directory.path().join("garbage.rows")));
}

/// A stream erased from the store while the cache was not attached (the
/// removals journal replays before the engine opens) is forgotten by the cache,
/// so the next stream starts with every row.
#[test]
fn stream_erased_from_the_store_is_forgotten_by_the_cache() {
    let f = Fixture::new();
    let first = f.export();
    f.engine.commit(&first.token).unwrap();
    detach(&f.store);
    f.store
        .with_conn(|c| c.execute("DELETE FROM oc_rows_cut WHERE ref=?1", [&f.reference]))
        .unwrap();
    let _engine = f.reopen();
    assert_eq!(tag(&f), None);
    assert_eq!(count(&f.store, "SELECT COUNT(*) FROM scan.oc_rows_hash"), 0);
    assert_eq!(records(&f.export().segment).len(), 5);
}

/// A store in the layout before the move: the scan tables and `oc_rows_hash`
/// inside `store.db`, created by the same migrations that created them then.
struct Legacy {
    directory: tempfile::TempDir,
    store: Arc<SqliteStore>,
    config: Config,
}

impl Legacy {
    fn new(rows: i64) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let store = Arc::new(
            crate::removals::open(&StorageDescriptor {
                module_id: "thalamus-harness".into(),
                storage_namespace: "thalamus-harness".into(),
                isolation: Isolation::Module,
                backend: StorageBackend::Sqlite {
                    path: directory
                        .path()
                        .join("store.db")
                        .to_str()
                        .unwrap()
                        .to_owned(),
                },
            })
            .unwrap(),
        );
        for (namespace, statements) in [
            ("harness_opencode_rows", include_str!("../schema.sql")),
            (
                "harness_opencode_agent_data",
                "CREATE TABLE oc_agent_bundle(cut TEXT NOT NULL,ref TEXT NOT NULL,bundle TEXT NOT NULL,PRIMARY KEY(cut,ref));
                 CREATE TABLE oc_agent_stream(ref TEXT PRIMARY KEY,segment TEXT NOT NULL);
                 CREATE TABLE oc_agent_reply(cut TEXT NOT NULL,op TEXT NOT NULL,reply TEXT NOT NULL,PRIMARY KEY(cut,op));",
            ),
            ("harness_head_backup_scan", include_str!("../incremental.sql")),
        ] {
            store
                .migrate(namespace, &[Migration { version: 1, statements }])
                .unwrap();
        }
        store.with_conn(|c| populate(c, rows)).unwrap();
        Self {
            config: Config {
                database: directory.path().join("absent-opencode.db"),
                server_url: "http://127.0.0.1:1".into(),
                busy_timeout_ms: 100,
            },
            directory,
            store,
        }
    }
    fn open(&self) -> Result<Option<Engine>> {
        Engine::open(self.store.clone(), Some(self.config.clone()))
    }
}

/// Rows shaped like production's: long references, OpenCode-style keys and
/// SHA-256 hashes, spread over many references.
fn populate(c: &Connection, rows: i64) -> rusqlite::Result<()> {
    let refs = 50;
    c.execute_batch("BEGIN")?;
    c.execute(
        "WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM n WHERE i<?1-1)
         INSERT INTO oc_rows_cut SELECT 'opencode-session:/Users/someone/Work/Projects/thalamus:ses_'||printf('%026d',i),'cut-'||i,1000+i,'opencode-v1-rows:1:'||hex(zeroblob(32)) FROM n",
        [refs],
    )?;
    let reference = format!(
        "'opencode-session:/Users/someone/Work/Projects/thalamus:ses_'||printf('%026d',i%{refs})"
    );
    c.execute(
        &format!("WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM n WHERE i<?1-1)
         INSERT INTO hb_scan_row SELECT {reference},CASE i%3 WHEN 0 THEN 'part' WHEN 1 THEN 'message' ELSE 'session' END,'prt_'||printf('%026d',i),i,i*7,'ses_'||printf('%026d',i%977),'msg_'||printf('%026d',i%4049),i*3,CASE WHEN i%1000=0 THEN 1 ELSE 0 END,i,0,i%11 FROM n"),
        [rows],
    )?;
    c.execute(
        &format!("WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM n WHERE i<?1-1)
         INSERT INTO oc_rows_hash SELECT {reference},CASE i%3 WHEN 0 THEN 'part' WHEN 1 THEN 'message' ELSE 'session' END,'prt_'||printf('%026d',i),lower(hex(randomblob(32))) FROM n"),
        [rows * 95 / 100],
    )?;
    c.execute(
        &format!("WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM n WHERE i<?1-1)
         INSERT INTO hb_scan_dirty SELECT {reference},CASE i%3 WHEN 0 THEN 'part' WHEN 1 THEN 'message' ELSE 'session' END,'prt_'||printf('%026d',i) FROM n"),
        [rows / 3],
    )?;
    c.execute(
        &format!(
            "WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM n WHERE i<?1-1)
         INSERT INTO hb_scan_owner SELECT 'ses_'||printf('%026d',i),{reference} FROM n"
        ),
        [refs * 4],
    )?;
    c.execute_batch(
        "INSERT INTO hb_scan_state VALUES ('census_sequence','4'),('rotation_after','\"x\"');
         INSERT INTO oc_rows_prepare VALUES ('tok-1','opencode-session:/Users/someone/Work/Projects/thalamus:ses_00000000000000000000000000','tok-1','cut-0',1500,'fmt','/nowhere',500,'00');
         INSERT INTO hb_scan_cut VALUES ('tok-1'),('tok-orphan');
         INSERT INTO hb_scan_delta VALUES ('tok-1','part','prt_x','abc'),('tok-orphan','part','prt_y',NULL);
         COMMIT;",
    )
}

/// Every row of a table, in a comparable order.
fn rows_of(c: &Connection, schema: &str, table: &str) -> Vec<String> {
    let mut q = c
        .prepare(&format!("SELECT * FROM {schema}.{table}"))
        .unwrap();
    let width = q.column_count();
    let mut rows: Vec<String> = q
        .query_map([], |r| {
            (0..width)
                .map(|i| r.get::<_, rusqlite::types::Value>(i))
                .collect::<rusqlite::Result<Vec<_>>>()
                .map(|v| format!("{v:?}"))
        })
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    rows.sort();
    rows
}

const COPIED: [&str; 6] = [
    "hb_scan_state",
    "hb_scan_owner",
    "hb_scan_row",
    "hb_scan_dirty",
    "hb_scan_delta",
    "oc_rows_hash",
];

fn snapshot(store: &SqliteStore) -> Vec<Vec<String>> {
    store
        .with_conn(|c| Ok(COPIED.map(|t| rows_of(c, "main", t)).to_vec()))
        .unwrap()
}

fn store_bytes(store: &SqliteStore) -> i64 {
    count(
        store,
        "SELECT (SELECT page_count FROM pragma_page_count())*(SELECT page_size FROM pragma_page_size())",
    )
}

/// After a completed move: every row is in `scan.db` exactly once, none is left
/// in `store.db`, each reference's hashes name its cut, and the store shrank.
fn assert_moved(legacy: &Legacy, before: &[Vec<String>], bytes_before: i64) {
    let after: Vec<Vec<String>> = legacy
        .store
        .with_conn(|c| {
            let mut tables = COPIED.map(|t| rows_of(c, "scan", t)).to_vec();
            // Orphaned deltas without a store preparation are dropped on open.
            tables[4].retain(|r| !r.contains("tok-orphan"));
            Ok(tables)
        })
        .unwrap();
    let mut expected = before.to_vec();
    expected[4].retain(|r| !r.contains("tok-orphan"));
    assert_eq!(after, expected);
    legacy
        .store
        .with_conn(|c| {
            assert_eq!(
                rows_of(c, "scan", "hb_scan_cut"),
                vec![format!(
                    "{:?}",
                    vec![
                        rusqlite::types::Value::Text("tok-1".into()),
                        rusqlite::types::Value::Text(
                            "opencode-session:/Users/someone/Work/Projects/thalamus:ses_00000000000000000000000000".into()
                        ),
                        rusqlite::types::Value::Text("cut-0".into()),
                    ]
                )]
            );
            for table in scan_file::MOVED {
                let left: bool = c.query_row(
                    "SELECT EXISTS(SELECT 1 FROM main.sqlite_master WHERE name=?1)",
                    [table],
                    |r| r.get(0),
                )?;
                assert!(!left, "{table} is still in store.db");
            }
            let untagged: i64 = c.query_row(
                "SELECT COUNT(*) FROM main.oc_rows_cut c LEFT JOIN scan.oc_rows_hash_cut t ON t.ref=c.ref WHERE t.cut_id IS NOT c.cut_id",
                [],
                |r| r.get(0),
            )?;
            assert_eq!(untagged, 0);
            Ok(())
        })
        .unwrap();
    assert_eq!(
        count(
            &legacy.store,
            &format!(
                "SELECT MAX(version) FROM cortexkit_schema_version WHERE namespace='{}'",
                scan_file::NAMESPACE
            )
        ),
        2
    );
    let bytes_after = store_bytes(&legacy.store);
    assert!(
        bytes_after * 4 < bytes_before,
        "store.db did not shrink: {bytes_before} -> {bytes_after}"
    );
    assert!(!legacy.directory.path().join("scan.db.building").exists());
}

/// The move survives a crash after each of its steps: the copy built, the copy
/// placed, the originals dropped, and the store compacted. Every retry ends with
/// each row in the cache exactly once.
#[test]
fn scan_tables_move_once_and_survive_a_crash_at_every_step() {
    for point in [
        None,
        Some("scan_move_copied"),
        Some("scan_move_placed"),
        Some("scan_move_dropped"),
        Some("scan_move_compacted"),
    ] {
        let legacy = Legacy::new(20_000);
        let before = snapshot(&legacy.store);
        let bytes_before = store_bytes(&legacy.store);
        if let Some(point) = point {
            crash_at(point);
            let error = legacy
                .open()
                .err()
                .expect("the crash point was not reached");
            assert!(error.to_string().contains(point), "{point}: {error}");
        }
        legacy.open().unwrap().unwrap();
        assert_moved(&legacy, &before, bytes_before);
    }
}

/// Once recorded, the move never runs again: a later start keeps the cache it
/// finds instead of rebuilding it from tables that are gone.
#[test]
fn scan_table_move_never_runs_twice() {
    let legacy = Legacy::new(2_000);
    legacy.open().unwrap().unwrap();
    let rows = count(&legacy.store, "SELECT COUNT(*) FROM scan.hb_scan_row");
    legacy.open().unwrap().unwrap();
    assert_eq!(
        count(&legacy.store, "SELECT COUNT(*) FROM scan.hb_scan_row"),
        rows
    );
    // The move's own steps check the record too, not only the open that
    // decides whether to run them.
    scan_file::finish(&legacy.store, legacy.directory.path()).unwrap();
    assert_eq!(
        count(&legacy.store, "SELECT COUNT(*) FROM scan.hb_scan_row"),
        rows
    );
    assert_eq!(rows, 2_000);
}

/// What the build before the move finds when it opens a moved store: its scan
/// migration is already recorded, so it does not recreate the tables, and its
/// first scan query fails on the missing table. It refuses to run head backup
/// for OpenCode rather than rebuilding an empty cache and resending every row.
#[test]
fn an_older_build_finds_no_scan_tables_and_does_not_recreate_them() {
    let legacy = Legacy::new(2_000);
    legacy.open().unwrap().unwrap();
    let outcome = legacy
        .store
        .migrate(
            "harness_head_backup_scan",
            &[Migration {
                version: 1,
                statements: include_str!("../incremental.sql"),
            }],
        )
        .unwrap();
    assert_eq!(outcome.applied, 0);
    assert!(!outcome.store_ahead());
    let older = Connection::open(legacy.directory.path().join("store.db")).unwrap();
    for query in [
        "SELECT data FROM hb_scan_state WHERE key='census'",
        "SELECT COUNT(*) FROM hb_scan_row",
        "SELECT hash FROM oc_rows_hash WHERE ref='x'",
    ] {
        let error = older
            .query_row(query, [], |r| r.get::<_, rusqlite::types::Value>(0))
            .unwrap_err();
        assert!(
            error.to_string().contains("no such table"),
            "{query}: {error}"
        );
    }
    let stream_tables: i64 = older
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE name IN ('oc_rows_cut','oc_rows_prepare','oc_rows_pending')",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        stream_tables, 3,
        "the stream's own records must stay in store.db"
    );
}

/// The move at production size: `THALAMUS_SCAN_MOVE_ROWS` scan rows (default
/// 3,300,000, which builds about the 2.1 GB of scan tables measured in production) with matching hash and
/// dirty tables. Prints the time and the peak extra disk the move used. Run on
/// Linux in release mode with --ignored --nocapture.
#[cfg(unix)]
#[test]
#[ignore = "release-mode capacity measurement; run by hand"]
fn scan_table_move_time_and_peak_disk_at_production_size() {
    let rows: i64 = std::env::var("THALAMUS_SCAN_MOVE_ROWS")
        .ok()
        .map_or(3_300_000, |v| v.parse().unwrap());
    let started = Instant::now();
    let legacy = Legacy::new(rows);
    legacy
        .store
        .with_conn(|c| c.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(())))
        .unwrap();
    let directory = legacy.directory.path().to_owned();
    let size = |name: &str| std::fs::metadata(directory.join(name)).map_or(0, |m| m.len());
    let before = size("store.db");
    println!(
        "built a {rows}-row legacy store in {:?}: store.db {} MiB",
        started.elapsed(),
        before >> 20
    );
    let tables: Vec<(String, i64)> = legacy
        .store
        .with_conn(|c| {
            let mut q = c.prepare(
                "SELECT name,SUM(pgsize) FROM dbstat WHERE name LIKE 'hb_scan%' OR name LIKE 'oc_rows_hash%' OR name LIKE 'sqlite_autoindex_hb%' GROUP BY name ORDER BY 2 DESC",
            )?;
            let rows = q.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?;
            rows.collect()
        })
        .unwrap_or_default();
    for (name, bytes) in tables {
        println!("  {name}: {} MiB", bytes >> 20);
    }
    // Free disk space, read from `df` because this crate forbids unsafe code and
    // so can't ask the operating system directly. It is sampled often, because the
    // VACUUM's temporary copy takes real disk space yet never shows in a directory
    // listing: SQLite deletes its name as soon as it opens it.
    let free = |path: &Path| -> u64 {
        let output = std::process::Command::new("df")
            .arg("-Pk")
            .arg(path)
            .output()
            .unwrap();
        let text = String::from_utf8(output.stdout).unwrap();
        let line = text.lines().nth(1).unwrap();
        line.split_whitespace()
            .nth(3)
            .unwrap()
            .parse::<u64>()
            .unwrap()
            * 1024
    };
    // Bytes in the data directory per file family, to say where a peak came from.
    let families = |directory: &Path| -> [u64; 3] {
        let mut sizes = [0u64; 3];
        for entry in std::fs::read_dir(directory).unwrap().flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            let bytes = entry.metadata().map_or(0, |m| m.len());
            let family = if name.starts_with("scan.db.building") {
                2
            } else if name.starts_with("scan.db") {
                1
            } else {
                0
            };
            sizes[family] += bytes;
        }
        sizes
    };
    let temporary = std::env::temp_dir();
    let start_free = free(&directory);
    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let sampler = {
        let done = done.clone();
        let directory = directory.clone();
        std::thread::spawn(move || {
            let started = Instant::now();
            let mut samples = Vec::new();
            while !done.load(std::sync::atomic::Ordering::Relaxed) {
                samples.push((
                    started.elapsed().as_millis(),
                    free(&directory),
                    families(&directory),
                ));
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
            samples
        })
    };
    let moved = Instant::now();
    legacy.open().unwrap().unwrap();
    let elapsed = moved.elapsed();
    done.store(true, std::sync::atomic::Ordering::Relaxed);
    let samples = sampler.join().unwrap();
    let same_volume = {
        use std::os::unix::fs::MetadataExt;
        std::fs::metadata(&directory).unwrap().dev() == std::fs::metadata(&temporary).unwrap().dev()
    };
    let mib = |bytes: u64| bytes >> 20;
    let peak = samples
        .iter()
        .max_by_key(|(_, free, _)| start_free.saturating_sub(*free))
        .unwrap();
    println!(
        "move took {elapsed:?}; store.db {} MiB -> {} MiB; scan.db {} MiB; peak extra disk {} MiB at {} ms (store files {} MiB, scan.db {} MiB, building {} MiB; temporary directory on the same volume: {same_volume})",
        mib(before),
        mib(size("store.db")),
        mib(size("scan.db")),
        mib(start_free.saturating_sub(peak.1)),
        peak.0,
        mib(peak.2[0]),
        mib(peak.2[1]),
        mib(peak.2[2]),
    );
    let mut next = 0;
    for (at, free, files) in &samples {
        if *at >= next {
            println!(
                "  {at:>6} ms: extra {:>5} MiB; store files {:>5} MiB, scan.db {:>5} MiB, building {:>5} MiB",
                mib(start_free.saturating_sub(*free)),
                mib(files[0]),
                mib(files[1]),
                mib(files[2])
            );
            next = at + 1000;
        }
    }
    assert_eq!(
        count(&legacy.store, "SELECT COUNT(*) FROM scan.hb_scan_row"),
        rows
    );
}

/// A store and OpenCode database exactly as the deployed build (4603c86f6)
/// left them after OpenCode head backup passes, captured with `sqlite3 .dump`.
/// The move keeps every scan row and hash, the reference's hashes name its
/// committed cut, and the next cut sends only the row that changed since.
#[test]
fn a_store_written_by_the_deployed_build_moves_and_continues_from_its_cut() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("store.db");
    Connection::open(&path)
        .unwrap()
        .execute_batch(include_str!("deployed_4603c86f6/store.sql"))
        .unwrap();
    let database = directory.path().join("opencode.db");
    let opencode = Connection::open(&database).unwrap();
    opencode
        .execute_batch(include_str!("deployed_4603c86f6/opencode.sql"))
        .unwrap();
    opencode
        .execute_batch("PRAGMA journal_mode=WAL; PRAGMA user_version=1;")
        .unwrap();
    drop(opencode);
    let reference = "42bc82f60dac4202db93d9476d9e573b".to_owned();
    let cut = "be079b03-8e1e-4323-a898-a9375aa938e8";
    let before: Vec<Vec<String>> = {
        let conn = Connection::open(&path).unwrap();
        [
            "hb_scan_state",
            "hb_scan_owner",
            "hb_scan_row",
            "oc_rows_hash",
        ]
        .map(|t| rows_of(&conn, "main", t))
        .to_vec()
    };
    assert_eq!(
        before[3].len(),
        3,
        "the captured store holds the cut's hashes"
    );
    let rowids_before = {
        let conn = Connection::open(&path).unwrap();
        rowid_tables(&conn)
    };
    let store = Arc::new(
        crate::removals::open(&StorageDescriptor {
            module_id: "thalamus-harness".into(),
            storage_namespace: "thalamus-harness".into(),
            isolation: Isolation::Module,
            backend: StorageBackend::Sqlite {
                path: path.to_str().unwrap().to_owned(),
            },
        })
        .unwrap(),
    );
    let engine = Engine::open(
        store.clone(),
        Some(Config {
            database,
            server_url: "http://127.0.0.1:1".into(),
            busy_timeout_ms: 100,
        }),
    )
    .unwrap()
    .unwrap();
    engine.enable_incremental().unwrap();
    let after: Vec<Vec<String>> = store
        .with_conn(|c| {
            Ok([
                "hb_scan_state",
                "hb_scan_owner",
                "hb_scan_row",
                "oc_rows_hash",
            ]
            .map(|t| rows_of(c, "scan", t))
            .to_vec())
        })
        .unwrap();
    assert_eq!(after, before);
    // The VACUUM keeps every rowid of a table that has an index, and keeps the
    // order of every table's rows; only the reviewed tables get fresh rowids.
    let rowids_after = store.with_conn(|c| Ok(rowid_tables(c))).unwrap();
    for (table, (with_rowid, in_order)) in &rowids_before {
        if scan_file::MOVED.contains(&table.as_str()) {
            continue;
        }
        let (now_with_rowid, now_in_order) = &rowids_after[table];
        assert!(
            now_in_order
                .iter()
                .filter(|r| in_order.contains(r))
                .eq(in_order.iter()),
            "{table} rows changed or changed order"
        );
        if !scan_file::RENUMBERED_BY_VACUUM.contains(&table.as_str()) {
            assert!(
                with_rowid.iter().all(|r| now_with_rowid.contains(r)),
                "{table} rowids changed"
            );
        }
    }
    assert!(rowids_before.values().any(|(rows, _)| !rows.is_empty()));
    store
        .with_conn(|c| {
            for table in scan_file::MOVED {
                let left: bool = c.query_row(
                    "SELECT EXISTS(SELECT 1 FROM main.sqlite_master WHERE name=?1)",
                    [table],
                    |r| r.get(0),
                )?;
                assert!(!left, "{table} is still in store.db");
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(
        store
            .with_conn(|c| c.query_row(
                "SELECT cut_id FROM scan.oc_rows_hash_cut WHERE ref=?1",
                [&reference],
                |r| r.get::<_, String>(0)
            ))
            .unwrap(),
        cut
    );
    let heads = [(reference.clone(), "head".to_owned())];
    engine.observe_heads(&heads, 1).unwrap();
    assert!(
        engine
            .prepare_changes(&reference, &directory.path().join("unchanged.rows"), false)
            .unwrap()
            .is_none(),
        "rows the stream already holds were sent again"
    );
    Connection::open(directory.path().join("opencode.db"))
        .unwrap()
        .execute(
            "UPDATE message SET data=?1,time_updated=3 WHERE id='msg-head'",
            [r#"{"role":"assistant","time":{"completed":3},"text":"edited after the move"}"#],
        )
        .unwrap();
    engine.observe_heads(&heads, 2).unwrap();
    let next = engine
        .prepare_changes(&reference, &directory.path().join("next.rows"), false)
        .unwrap()
        .unwrap();
    assert_eq!(next.cut.base_cut.as_deref(), Some(cut));
    let sent = records(&next.segment);
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert!(
        matches!(&sent[0], Record::Row { table, key, .. } if table == "message" && key == "msg-head")
    );
    engine.commit(&next.token).unwrap();
}

/// Confirming a cut the store already holds succeeds only for the preparation
/// that recorded it. A fold naming the same cut with a different length is
/// refused as stale, as before the confirmation became repeatable.
#[test]
fn staged_commit_is_repeated_only_for_the_same_preparation() {
    let source = Fixture::new();
    let receiver = Fixture::new();
    let first = source.export();
    let staged = receiver.engine.stage(&first.segment, None).unwrap();
    receiver.engine.commit_staged(&staged).unwrap();
    receiver.engine.commit_staged(&staged).unwrap();
    let other = receiver.directory.path().join("other.fold");
    {
        let from = Connection::open(&staged.path).unwrap();
        let mut to = Connection::open(&other).unwrap();
        rusqlite::backup::Backup::new(&from, &mut to)
            .unwrap()
            .run_to_completion(i32::MAX, std::time::Duration::ZERO, None)
            .unwrap();
        to.execute("UPDATE stage_cut SET end_offset=end_offset+1", [])
            .unwrap();
    }
    let different = Staged::open(&other).unwrap();
    assert_eq!(different.cut.cut_id, staged.cut.cut_id);
    let error = receiver.engine.commit_staged(&different).unwrap_err();
    assert!(error.to_string().contains("stale_preparation"), "{error}");
}

/// The move that runs after opening resumes after a restart part-way through:
/// a crash at any step leaves the engine refusing with the reason, and the
/// next start finishes the move from the step it reached, once.
#[test]
fn deferred_move_resumes_after_a_restart_at_every_step() {
    for point in [
        "scan_move_copied",
        "scan_move_placed",
        "scan_move_dropped",
        "scan_move_compacted",
    ] {
        let legacy = Legacy::new(5_000);
        let before = snapshot(&legacy.store);
        let bytes_before = store_bytes(&legacy.store);
        let engine = Engine::open_deferred(legacy.store.clone(), Some(legacy.config.clone()))
            .unwrap()
            .unwrap();
        assert_eq!(engine.scan_phase(), scan_file::Phase::Moving);
        assert!(engine
            .require_scan()
            .unwrap_err()
            .to_string()
            .contains("scan_cache_moving"));
        crash_at(point);
        let reported = Arc::new(std::sync::Mutex::new(Vec::new()));
        let sink = reported.clone();
        engine
            .start_scan_move(move |reason| sink.lock().unwrap().push(reason))
            .unwrap()
            .unwrap()
            .join()
            .unwrap();
        let failed = engine.require_scan().unwrap_err().to_string();
        assert!(failed.contains(point), "{point}: {failed}");
        assert!(reported.lock().unwrap().last().unwrap().is_some());
        drop(engine);
        let engine = Engine::open_deferred(legacy.store.clone(), Some(legacy.config.clone()))
            .unwrap()
            .unwrap();
        let reported = Arc::new(std::sync::Mutex::new(Vec::new()));
        let sink = reported.clone();
        engine
            .start_scan_move(move |reason| sink.lock().unwrap().push(reason))
            .unwrap()
            .expect("the move had not finished")
            .join()
            .unwrap();
        assert_eq!(engine.scan_phase(), scan_file::Phase::Ready, "{point}");
        assert_eq!(reported.lock().unwrap().last().unwrap(), &None);
        assert_moved(&legacy, &before, bytes_before);
        let reopened = Engine::open_deferred(legacy.store.clone(), Some(legacy.config.clone()))
            .unwrap()
            .unwrap();
        assert_eq!(reopened.scan_phase(), scan_file::Phase::Ready);
        assert!(reopened.start_scan_move(|_| {}).unwrap().is_none());
    }
}

/// Every rowid table in `main`: its rows with their rowids, and its rows in
/// rowid order without them.
fn rowid_tables(c: &Connection) -> std::collections::BTreeMap<String, (Vec<String>, Vec<String>)> {
    let tables: Vec<String> = c
        .prepare("SELECT name FROM pragma_table_list WHERE schema='main' AND type='table' AND wr=0 AND name NOT LIKE 'sqlite_%'")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    tables
        .into_iter()
        .map(|table| {
            let read = |sql: String| -> Vec<String> {
                let mut q = c.prepare(&sql).unwrap();
                let width = q.column_count();
                q.query_map([], |r| {
                    (0..width)
                        .map(|i| r.get::<_, rusqlite::types::Value>(i))
                        .collect::<rusqlite::Result<Vec<_>>>()
                        .map(|v| format!("{v:?}"))
                })
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap()
            };
            let with_rowid = read(format!(
                "SELECT rowid,* FROM main.\"{table}\" ORDER BY rowid"
            ));
            let in_order = read(format!("SELECT * FROM main.\"{table}\" ORDER BY rowid"));
            (table, (with_rowid, in_order))
        })
        .collect()
}
