use super::*;
use crate::settings::Problem;
use subc_protocol::session::HealthStatus;

fn person_reads(error: impl Into<Error>) -> String {
    let sentence = start_sentence(&error.into());
    assert!(relayed(&sentence), "{sentence}");
    sentence
}

/// The daemon's rule for a health summary, which it drops when it breaks the rule.
fn relayed(sentence: &str) -> bool {
    sentence.chars().count() <= HEALTH_SUMMARY_MAX_CHARS
        && !sentence
            .chars()
            .any(|c| c.is_control() || matches!(c, '{' | '[' | '`'))
}

#[test]
fn a_store_that_does_not_open_is_named_by_its_cause() {
    let folder = tempfile::tempdir().unwrap();
    let path = folder.path().join("store.db");
    let descriptor = serde_json::from_value(crate::tests::ack(&path).storage.unwrap()).unwrap();
    let opened = |descriptor| {
        crate::removals::open(descriptor)
            .err()
            .map(|error| StoreNotOpened {
                error,
                folder: folder.path().to_owned(),
            })
    };
    let held = cortexkit_store::acquire_store_lease(&descriptor).unwrap();
    assert_eq!(person_reads(opened(&descriptor).unwrap()), STORE_IN_USE);
    drop(held);

    let not_opened = |error| StoreNotOpened {
        error,
        folder: "/home/me/data".into(),
    };
    #[cfg(unix)]
    assert_eq!(
        person_reads(not_opened(StoreError::Io(io::Error::from_raw_os_error(13)))),
        "Your account can't open the data of Third-Party Harnesses. Give it the rights to the folder /home/me/data, and it starts by itself."
    );
    for full in [
        StoreError::StorageFull("database or disk is full".into()),
        // The system's own number for a full disk.
        StoreError::Io(io::Error::from_raw_os_error(if cfg!(windows) {
            112
        } else {
            28
        })),
    ] {
        assert_eq!(person_reads(not_opened(full)), DISK_FULL);
    }
}

#[test]
fn start_distinguishes_full_and_damaged_sqlite_by_code_even_with_misleading_text() {
    use rusqlite::{ffi, Error::SqliteFailure};

    let cause = |code, message: &str| SqliteFailure(ffi::Error::new(code), Some(message.into()));
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("store.db");
    std::fs::write(&path, [b'X'; 4096]).unwrap();
    let descriptor = serde_json::from_value(crate::tests::ack(&path).storage.unwrap()).unwrap();
    let error = crate::removals::open(&descriptor).err().unwrap();
    assert!(error.is_damaged());
    let content = std::fs::read(&path).unwrap();
    assert_eq!(person_reads(error), STORE_DAMAGED);
    assert_eq!(content, [b'X'; 4096], "the damaged file was changed");

    let space = tempfile::tempdir().unwrap();
    let path = space.path().join("store.db");
    let descriptor = serde_json::from_value(crate::tests::ack(&path).storage.unwrap()).unwrap();
    let store = cortexkit_store::open_sqlite(&descriptor).unwrap();
    store
        .with_conn(|db| {
            db.execute_batch("CREATE TABLE write_probe(body BLOB)")?;
            let pages: u32 = db.query_row("PRAGMA page_count", [], |row| row.get(0))?;
            db.pragma_update(None, "max_page_count", pages)
        })
        .unwrap();
    let full = store
        .with_conn_fenced(|db| db.execute("INSERT INTO write_probe VALUES (zeroblob(100000))", []))
        .unwrap_err();
    assert!(full.is_storage_full());
    assert_eq!(person_reads(full), DISK_FULL);
    assert_eq!(
        person_reads(cause(ffi::SQLITE_FULL, "write failed")),
        DISK_FULL
    );
    let misleading = "database or disk is full";
    let corrupt = cause(ffi::SQLITE_CORRUPT_INDEX, misleading);
    assert!(cortexkit_store::sqlite_error_is_damaged(&corrupt));
    assert_eq!(person_reads(corrupt), STORE_DAMAGED);
}

/// A sender tries a `transient` refusal again, and that would never end.
#[test]
fn a_request_is_refused_for_good_only_while_the_database_is_damaged() {
    let request = subc_protocol::Frame::build(
        subc_protocol::FrameType::Request,
        super::super::flags(),
        3,
        1,
        7,
        b"{}".to_vec(),
    )
    .unwrap();
    let body = |why| -> serde_json::Value {
        let refused = super::super::not_served(&request, why).unwrap();
        serde_json::from_slice(&refused.body).unwrap()
    };
    assert_eq!(
        body(STORE_DAMAGED),
        serde_json::json!({"code": "host_unavailable", "message": STORE_DAMAGED,
            "detail": {"host_error": "store_damaged"}})
    );
    assert_eq!(
        body(DISK_FULL),
        serde_json::json!({"code": "transient", "message": DISK_FULL})
    );
}

#[test]
fn any_other_cause_is_shown_and_fits_the_daemons_rule_for_a_summary() {
    assert_eq!(
        person_reads("the folder /data/holders can't be read: Permission denied"),
        "Third-Party Harnesses can't start: the folder /data/holders can't be read: Permission denied. It tries again by itself."
    );
    let long = person_reads(format!("{{\"a\": [`b`]}}\n{}", "x".repeat(500)));
    assert!(long.contains("(\"a\": ('b')) xxx"), "{long}");
    assert!(long.ends_with("…. It tries again by itself."), "{long}");
}

#[tokio::test]
async fn a_held_start_sends_facts_without_reading_the_error_text() {
    use HarnessCause as Cause;
    let health = std::sync::Arc::new(Health::default());
    let serving = watch::Sender::new(Serving::Starting);
    let drain = Drain::default();
    let mut hold = Hold::new(&health, &serving, &drain);
    for (error, expected) in [
        (RestoreCutOff.into(), Cause::RestoreUnfinished),
        (
            "a restore from the backup stopped halfway".into(),
            Cause::StartFailed,
        ),
        (
            StoreNotOpened {
                error: StoreError::Io(io::Error::from(io::ErrorKind::PermissionDenied)),
                folder: "/fixture/private".into(),
            }
            .into(),
            Cause::FolderClosed {
                folder: "/fixture/private".into(),
            },
        ),
        (
            StoreNotOpened {
                error: StoreError::StorageFull("synthetic failure".into()),
                folder: "/fixture/private".into(),
            }
            .into(),
            Cause::DataNotOpen,
        ),
        (
            StoreNotOpened {
                error: StoreError::Damaged("synthetic failure".into()),
                folder: "/fixture/private".into(),
            }
            .into(),
            Cause::DatabaseDamaged,
        ),
    ] {
        let damaged = expected == Cause::DatabaseDamaged;
        hold.start(&error);
        let (report, actual) = health.report_with_cause();
        assert_eq!(report.status == HealthStatus::Failing, damaged);
        assert_eq!(report.detail.as_deref(), Some(error.to_string().as_str()));
        assert_eq!(
            report.summary.as_deref(),
            Some(start_sentence(&error).as_str())
        );
        assert_eq!(actual, Some(expected));
        // What the service reads is built from the report, and it has to get an answer.
        let answer = crate::wire::health_check::body(health.clone()).await;
        assert_eq!(answer.unwrap()["status"] == "failing", damaged);
    }
}

#[test]
fn a_settings_problem_names_the_setting_first_and_never_a_value() {
    let problem = || {
        FileProblem::new(
            Path::new("/home/me/.config/cortexkit/thalamus-harness.jsonc"),
            Problem::new("/pi/enabeld", "unknown field"),
        )
    };
    let expected = "Third-Party Harnesses can't use its settings: /pi/enabeld in thalamus-harness.jsonc: unknown field. It starts by itself once this is corrected.";
    assert_eq!(settings_sentence(&problem().into()), expected);
    let refused = |file| SettingsRefused {
        said: "the CortexKit service refused the settings (value_invalid): x".into(),
        file,
    };
    assert_eq!(
        settings_sentence(&refused(Some(problem())).into()),
        expected
    );
    assert!(settings_sentence(&refused(None).into()).contains("(value_invalid): x"));
    for reason in ["r".repeat(300), "settings at \"/pi/env\": no".into()] {
        assert!(relayed(&approved_sentence(&reason)));
        assert!(relayed(&partly_approved_sentence(&reason)));
    }
}

/// A drain notice ends the wait at once and for good; a changed file ends it at once and
/// lets the start go on.
#[tokio::test(start_paused = true)]
async fn a_wait_ends_early_for_a_changed_file_or_a_drain() {
    let folder = tempfile::tempdir().unwrap();
    let file = folder.path().join("settings");
    let files = [file.as_path(), Path::new("/nowhere")];
    let (health, serving) = (Health::default(), watch::Sender::new(Serving::Starting));
    let drain = Drain::default();
    let hold = Hold::new(&health, &serving, &drain);
    let every = Duration::from_secs(30);
    let started = tokio::time::Instant::now();
    let before = stamps(files).await;
    assert!(hold.wait_for_files(every, files, before).await);
    assert!(
        started.elapsed() >= every,
        "an unchanged file ended the wait"
    );

    let started = tokio::time::Instant::now();
    std::fs::write(&file, "corrected").unwrap();
    assert!(hold.wait_for_files(every, files, before).await);
    assert!(started.elapsed() < Duration::from_secs(5));

    drain.on_draining(crate::drain::Notice {
        reason: subc_client_rs::RouteCloseReason::Disable,
        deadline: SystemTime::now(),
        accepting: false,
    });
    assert!(!hold.wait(every).await);
}

/// The power went while a restore exchanged the store's files. A start that made an empty store
/// in the gap would show no chats, and the restore would refuse to go on over it.
#[test]
fn a_restore_that_was_cut_off_holds_the_start_and_makes_no_store() {
    let folder = tempfile::tempdir().unwrap();
    let path = folder.path().join("store.db");
    let undo = folder.path().join("restore-undo/2026-12-26T10-00-00Z");
    std::fs::create_dir_all(&undo).unwrap();
    std::fs::write(undo.join("PLACING"), "{}").unwrap();
    let ack = crate::tests::ack(&path);
    let error = crate::wire::open_ledger(&ack)
        .err()
        .expect("the start is held");
    assert_eq!(person_reads(error), RESTORE_CUT_OFF);
    assert!(!path.exists());

    // The restore has settled it.
    std::fs::rename(undo.join("PLACING"), undo.join("PLACED")).unwrap();
    crate::wire::open_ledger(&ack).unwrap();
    assert!(path.exists());
}

#[test]
fn unreadable_store_high_water_holds_the_start() {
    let folder = tempfile::tempdir().unwrap();
    let path = folder.path().join("store.db");
    let ack = crate::tests::ack(&path);
    let sidecar = thalamus_high_water::sidecar_path(&path);
    #[cfg(unix)]
    std::os::unix::fs::symlink(folder.path(), &sidecar).unwrap();
    #[cfg(windows)]
    std::fs::create_dir(&sidecar).unwrap();
    let error = crate::wire::open_ledger(&ack)
        .err()
        .expect("the start is held");
    let said = person_reads(error);
    assert!(
        said.starts_with("Third-Party Harnesses can't read store.high-water:"),
        "{said}"
    );
    #[cfg(unix)]
    {
        assert_eq!(std::fs::read_link(&sidecar).unwrap(), folder.path());
        std::fs::remove_file(&sidecar).unwrap();
    }
    #[cfg(windows)]
    std::fs::remove_dir(&sidecar).unwrap();
    std::fs::write(&sidecar, b"broken contents").unwrap();
    crate::wire::open_ledger(&ack).unwrap();
    assert_ne!(std::fs::read(&sidecar).unwrap(), b"broken contents");
}
