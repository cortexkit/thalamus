//! Progress lines and pointer rules of `restore`, against small stores in private
//! temporary directories. No test waits on a real clock.

use super::*;
use cortexkit_store::{Migration, StorageBackend};
use progress::Reporter as _;
use serde_json::json;
use std::cell::Cell;
use std::io::{self, Write};
use std::rc::Rc;
use std::sync::{Arc, Mutex};

const DEMO: &[Migration] = &[
    Migration {
        version: 1,
        statements: "CREATE TABLE demo_items (id INTEGER PRIMARY KEY, body TEXT NOT NULL);",
    },
    Migration {
        version: 2,
        statements: "CREATE INDEX demo_items_body ON demo_items(body);",
    },
];

struct NoopReplay;

impl cortexkit_store::RemovalsHandler for NoopReplay {
    fn replay(
        &self,
        _tx: &rusqlite::Transaction<'_>,
        _record: &cortexkit_store::RemovalRecord,
    ) -> rusqlite::Result<()> {
        Ok(())
    }
}

static REPLAY: NoopReplay = NoopReplay;

fn module(default_dir: &Path) -> Module<'static> {
    Module {
        binary: "ck-contract-test",
        module_id: "contract-demo",
        high_water_module_id: "contract-demo",
        default_namespace: "default",
        default_dir: default_dir.to_path_buf(),
        identifying_namespaces: &["demo"],
        chains: vec![("demo".into(), 2)],
        check_versions: None,
        migrate: &|store| crate::restore_install::apply(&store, "demo", DEMO),
        check_placement: None,
        ask_run: None,
        confirm: None,
        undo_files: None,
        removals: Some(&REPLAY),
        chats: None,
        carry: None,
        payer: Some(Companion {
            namespace: "contract-payer",
            identifying_namespaces: &["demo"],
            chains: vec![("demo".into(), 2)],
        }),
        closed_history_local: &["leases"],
    }
}

fn descriptor(path: &Path, namespace: &str) -> cortexkit_store::StorageDescriptor {
    cortexkit_store::StorageDescriptor {
        module_id: "contract-demo".into(),
        storage_namespace: namespace.into(),
        isolation: cortexkit_store::Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: path.to_string_lossy().into_owned(),
        },
    }
}

/// A small plain store file at chain version 1, closed cleanly.
fn small_store(dir: &Path, namespace: &str, rows: usize) -> PathBuf {
    fs::create_dir_all(dir).unwrap();
    let path = dir.join(STORE_FILE);
    let store = cortexkit_store::open_sqlite(&descriptor(&path, namespace)).unwrap();
    store.migrate("demo", &DEMO[..1]).unwrap();
    store
        .with_conn_fenced(|tx| {
            for i in 0..rows {
                tx.execute(
                    "INSERT INTO demo_items (id, body) VALUES (?1, ?2)",
                    rusqlite::params![i as i64, format!("row-{i}-padding-padding-padding")],
                )?;
            }
            Ok(())
        })
        .unwrap();
    drop(store);
    path
}

/// A `Write` target shared with the test so lines can be inspected as they are written.
#[derive(Clone, Default)]
struct SharedBuf(Rc<std::cell::RefCell<Vec<u8>>>);

impl Write for SharedBuf {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.borrow_mut().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn lines_of(buf: &[u8]) -> Vec<serde_json::Value> {
    std::str::from_utf8(buf)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

#[test]
fn a_damaged_or_full_copy_keeps_the_restore_verification_refusal() {
    let path = Path::new("test-store");
    for (error, message) in [
        (
            StoreError::Damaged("database disk image is malformed".into()),
            "database disk image is malformed",
        ),
        (
            StoreError::StorageFull("database or disk is full".into()),
            "database or disk is full",
        ),
    ] {
        let legacy = open_refusal(StoreError::Backend(message.into()), path);
        let refusal = open_refusal(error, path);
        assert_eq!(refusal.code(), "verify-failed");
        assert_eq!(refusal.to_string(), legacy.to_string());
    }
}

#[test]
fn a_phase_that_makes_no_headway_prints_no_more_lines() {
    let millis = Rc::new(Cell::new(0u64));
    let clock_now = Rc::clone(&millis);
    let sink = SharedBuf::default();
    let mut reporter = progress::LineReporter::new(sink.clone(), move || {
        std::time::Duration::from_millis(clock_now.get())
    });

    reporter.begin(progress::BYTES, Some(10_485_760));
    assert_eq!(
        lines_of(&sink.0.borrow()).len(),
        1,
        "one line when the phase begins"
    );

    // A hung copy: the byte counter never moves while the clock runs far past 10 seconds.
    for step in 1..=60 {
        millis.set(step * 10_000);
        reporter.report(0);
    }
    assert_eq!(
        lines_of(&sink.0.borrow()).len(),
        1,
        "a standing counter must not print lines on a timer"
    );

    // Some headway once, then standing still again.
    millis.set(600_000);
    reporter.report(4096);
    assert_eq!(
        lines_of(&sink.0.borrow()).len(),
        2,
        "headway after 600s quiet prints one line"
    );
    millis.set(605_000);
    reporter.report(8192);
    assert_eq!(
        lines_of(&sink.0.borrow()).len(),
        2,
        "less than 10s since the last line"
    );
    millis.set(610_000);
    reporter.report(8192);
    assert_eq!(
        lines_of(&sink.0.borrow()).len(),
        3,
        "10s later, with headway, prints another"
    );
    for step in 62..=120 {
        millis.set(step * 10_000);
        reporter.report(8192);
    }
    assert_eq!(
        lines_of(&sink.0.borrow()).len(),
        3,
        "no line may follow when done stops increasing"
    );

    // A checks phase has `done` counting up and no `total` anywhere.
    reporter.begin(progress::CHECKS, None);
    for tick in 1..=30 {
        millis.set(2_000_000 + tick * 1_000);
        reporter.report(tick * 50);
    }
    let lines = lines_of(&sink.0.borrow());
    let checks: Vec<_> = lines
        .iter()
        .filter(|value| value["progress"]["what"] == json!("checks"))
        .collect();
    assert!(!checks.is_empty());
    assert!(checks
        .iter()
        .all(|value| value["progress"].get("total").is_none()));
    assert!(checks
        .windows(2)
        .all(|pair| pair[0]["progress"]["done"].as_u64().unwrap()
            < pair[1]["progress"]["done"].as_u64().unwrap()));
}

#[test]
fn progress_lines_print_at_most_once_every_ten_seconds_while_work_advances() {
    let millis = Rc::new(Cell::new(0u64));
    let clock_now = Rc::clone(&millis);
    // Record the clock reading at each flush, which happens once per line.
    struct TimedSink {
        times: Rc<std::cell::RefCell<Vec<u64>>>,
        clock: Rc<Cell<u64>>,
    }
    impl Write for TimedSink {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            Ok(buf.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            self.times.borrow_mut().push(self.clock.get());
            Ok(())
        }
    }
    let times = Rc::new(std::cell::RefCell::new(Vec::new()));
    let mut reporter = progress::LineReporter::new(
        TimedSink {
            times: Rc::clone(&times),
            clock: millis.clone(),
        },
        move || std::time::Duration::from_millis(clock_now.get()),
    );
    reporter.begin(progress::BYTES, Some(10_000_000));
    for second in 1..=45u64 {
        millis.set(second * 1_000);
        reporter.report(second * 100_000);
    }
    assert_eq!(
        times.borrow().as_slice(),
        &[0, 10_000, 20_000, 30_000, 40_000]
    );
}

type LineList = Arc<Mutex<Vec<String>>>;
type BeginList = Arc<Mutex<Vec<(&'static str, Option<u64>)>>>;

/// A reporter that prints a line at every report it receives, into a shared list.
struct EveryReport {
    lines: LineList,
    begins: BeginList,
    what: &'static str,
    total: Option<u64>,
}

impl EveryReport {
    fn shared() -> (progress::SharedReporter, LineList, BeginList) {
        let lines = Arc::new(Mutex::new(Vec::new()));
        let begins = Arc::new(Mutex::new(Vec::new()));
        let reporter = Self {
            lines: Arc::clone(&lines),
            begins: Arc::clone(&begins),
            what: progress::BYTES,
            total: None,
        };
        (Arc::new(Mutex::new(reporter)), lines, begins)
    }
}

impl progress::Reporter for EveryReport {
    fn begin(&mut self, what: &'static str, total: Option<u64>) {
        self.what = what;
        self.total = total;
        self.begins.lock().unwrap().push((what, total));
        self.report(0);
    }

    fn report(&mut self, done: u64) {
        let mut line = json!({"progress": {"what": self.what, "done": done}});
        if let Some(total) = self.total {
            line["progress"]["total"] = json!(total);
        }
        self.lines.lock().unwrap().push(line.to_string());
    }
}

#[test]
fn the_integrity_check_of_a_small_store_prints_lines_and_takes_its_handler_off() {
    let root = tempfile::tempdir().unwrap();
    let store_path = small_store(&root.path().join("src"), "default", 200);

    let (reporter, lines, begins) = EveryReport::shared();
    let (conn, _) = open_restored(&store_path, &root.path().join("live.db"), &reporter).unwrap();
    drop(conn);
    let begin_checks = begins
        .lock()
        .unwrap()
        .iter()
        .filter(|(what, total)| *what == "checks" && total.is_none())
        .count();
    assert_eq!(begin_checks, 1, "integrity check opened a checks phase");
    // One line from begin plus at least one from the check's own reports.
    assert!(
        lines.lock().unwrap().len() > begin_checks,
        "a small store's integrity check must produce report lines, got {:?}",
        lines.lock().unwrap()
    );

    // Now run a check through conn_phase on a connection we keep, and query it again
    // after conn_phase returns: no further reports may arrive once the phase ended.
    let (reporter2, lines2, _) = EveryReport::shared();
    let mut conn2 = open_read_only(&store_path).unwrap();
    progress::conn_phase(&mut conn2, &reporter2, |c| {
        c.query_row("PRAGMA integrity_check", [], |row| row.get::<_, String>(0))
    })
    .unwrap();
    let after_phase = lines2.lock().unwrap().len();
    assert!(after_phase > 1, "check itself reported work");
    conn2
        .query_row("PRAGMA integrity_check", [], |row| row.get::<_, String>(0))
        .unwrap();
    assert_eq!(
        lines2.lock().unwrap().len(),
        after_phase,
        "the progress handler must be removed when the phase ends"
    );
}

#[test]
fn a_full_small_restore_reports_every_check_and_copy_phase() {
    let root = tempfile::tempdir().unwrap();
    let store_path = small_store(&root.path().join("src"), "default", 200);
    let payer_path = small_store(&root.path().join("payer-src"), "contract-payer", 50);
    rusqlite::Connection::open(&payer_path)
        .unwrap()
        .execute_batch("CREATE TABLE payer_record (seq INTEGER PRIMARY KEY AUTOINCREMENT)")
        .unwrap();
    let pieces = root.path().join("pieces");
    fs::create_dir_all(&pieces).unwrap();
    {
        // Open a scratch store with a removals handler once so it writes a real,
        // valid journal, then keep only its `removals/` folder for the backup.
        let jpath = pieces.join("journal-store.db");
        let store = cortexkit_store::open_sqlite_with_removals(
            &descriptor(&jpath, "default"),
            cortexkit_store::SqliteOpenOptions::default(),
            &REPLAY,
        )
        .unwrap();
        store.migrate("demo", &DEMO[..1]).unwrap();
        drop(store);
    }
    let removals_folder = pieces.join("removals");
    assert!(removals_folder.join("journal").is_file());
    fs::create_dir_all(pieces.join("closed/heads")).unwrap();
    fs::write(pieces.join("closed/heads/head"), b"head-bytes").unwrap();

    let (reporter, lines, begins) = EveryReport::shared();
    let data = root.path().join("new-data");
    fs::create_dir(&data).unwrap();
    let backup = Backup {
        removals: Some(removals_folder),
        closed_history: Some(pieces.join("closed")),
        payer: Some(payer_path),
        undo_dir: None,
        ..Backup::default()
    };
    let placed = restore(
        &module(&data),
        &Request {
            scratch: store_path,
            into: data.clone(),
        },
        &backup,
        &mut Seen::default(),
        Fault::None,
        &reporter,
        |_| Ok(None),
    )
    .unwrap();
    assert!(placed.is_some());

    let begin_list = begins.lock().unwrap();
    assert_eq!(
        begin_list
            .iter()
            .filter(|(what, _)| *what == "bytes")
            .count(),
        4,
        "store, removals, closed-history and payer copies"
    );
    assert_eq!(
        begin_list
            .iter()
            .filter(|(what, _)| *what == "checks")
            .count(),
        4,
        "restored check, payer check, migration and migrated-copy check"
    );

    let parsed: Vec<serde_json::Value> = lines
        .lock()
        .unwrap()
        .iter()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert!(parsed
        .iter()
        .filter(|v| v["progress"]["what"] == json!("bytes"))
        .all(|v| !v["progress"]["total"].is_null()));
    assert!(parsed
        .iter()
        .filter(|v| v["progress"]["what"] == json!("checks"))
        .all(|v| v["progress"]["total"].is_null()));
    assert!(
        parsed.len() > 8,
        "work inside the phases reported lines too"
    );
}

#[test]
fn a_pointer_to_a_missing_caller_folder_holds_until_a_command_places_a_whole_set() {
    let root = tempfile::tempdir().unwrap();
    let store_path = small_store(&root.path().join("src"), "default", 20);
    let data = root.path().join("data");
    small_store(&data, "default", 5);
    let missing_undo = root.path().join("caller-undo-that-is-gone");

    let pointer =
        json!({"format": "restore-external-undo/v1", "path": missing_undo.to_string_lossy()});
    fs::write(data.join(EXTERNAL_UNDO_FILE), pointer.to_string()).unwrap();
    assert!(
        is_interrupted(&data),
        "missing undo folder with store.db present holds a start"
    );

    // `restore-install` places a whole set under the lease and clears the pointer.
    let placed = install_with_marker(
        &module(&data),
        &Request {
            scratch: store_path,
            into: data.clone(),
        },
        Fault::None,
        |_| Ok(None),
    )
    .unwrap();
    assert!(placed.store.exists());
    assert!(!data.join(EXTERNAL_UNDO_FILE).exists(), "pointer cleared");
    assert!(!is_interrupted(&data), "start no longer held");
}
