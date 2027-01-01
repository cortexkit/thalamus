use super::*;
use crate::agent_streams::producer::Driver;
use cortexkit_role_llm_runner::ops;
use serde_json::Value;
use std::io::Write;
use std::time::Duration;

fn drive(f: &Fixture, door: &Arc<StandInDoor>) -> Driver {
    let mut driver = Driver::new(producer::Parts {
        store: f.store.clone(),
        door: door.clone(),
        heads: Arc::new(producer::RunnerHeads::new(f.store.clone(), &f.runner)),
        hosts: Arc::new(FileHosts("fixture".into())),
        pacing: Pacing {
            backoff_start: Duration::ZERO,
            backoff_max: Duration::ZERO,
            ..Pacing::default()
        },
        restored: false,
        naming: agent_streams::ContainerNaming::SessionRef,
        stops: Arc::new(|_| {}),
    })
    .unwrap();
    f.runner.set_move_cover(driver.cover());
    driver
}

async fn head(f: &Fixture, binding: &Binding) -> Value {
    Box::pin(f.call(binding, ops::SESSION_HEAD, json!({})))
        .await
        .unwrap()
}

fn append(f: &Fixture) {
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(f._dir.path().join("stream-test.jsonl"))
        .unwrap();
    writeln!(file, "{{\"b\":2}}").unwrap();
}

fn refuse(door: &StandInDoor, code: &str) {
    door.refuse_next("session.admit", code, Value::Null);
}

fn updated(head: &Value) -> u64 {
    head["updated_at"].as_u64().unwrap()
}

fn unchanged_history(before: &Value, after: &Value) {
    for field in ["history_version", "first_ordinal", "last_ordinal", "head"] {
        assert_eq!(before[field], after[field], "backup touched {field}");
    }
}

async fn advance(seconds: u64) {
    tokio::time::advance(Duration::from_secs(seconds)).await;
}

fn set_move_fence(f: &Fixture, key: &str, moving: bool) {
    f.store
        .with_conn(|conn| {
            // The driver runs one round at a time. Install the store markers rather than
            // asking a move to wait for the background producer to cover the stream.
            if moving {
                conn.execute(
                    "INSERT INTO runner_move_cut VALUES (?1, '[]', 'prepared')",
                    [CUT],
                )?;
                conn.execute(
                    "INSERT INTO runner_move_freeze VALUES (?1, ?2, ?1, ?1)",
                    [key, CUT],
                )?;
            } else {
                conn.execute("DELETE FROM runner_move_freeze WHERE session_ref=?1", [key])?;
                conn.execute("DELETE FROM runner_move_cut WHERE cut_id=?1", [CUT])?;
            }
            Ok(())
        })
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn head_backup_behind_yields_to_elsewhere_and_recovers() {
    let (mut f, binding, reference) = idle().await;
    let key = &reference.r#ref;
    let door = Arc::new(StandInDoor::uploading());
    let mut driver = drive(&f, &door);
    driver.settle().await;
    let healthy = head(&f, &binding).await;
    assert!(healthy.get("backup").is_none());
    let mut notifications = f.runner.store.changes(key);
    append(&f);
    advance(30).await;
    for seconds in [0, 899] {
        advance(seconds).await;
        refuse(&door, "unavailable");
        driver.round().await;
        assert_eq!(head(&f, &binding).await, healthy);
        assert!(!notifications.has_changed().unwrap());
    }

    advance(1).await;
    refuse(&door, "unavailable");
    driver.round().await;
    let behind = head(&f, &binding).await;
    assert_eq!(behind["backup"]["state"], "behind");
    assert_eq!(
        behind["backup"]["causes"][0]["code"],
        "provider_unreachable"
    );
    let since = behind["backup"]["since_ms"].as_u64().unwrap();
    assert!(updated(&behind) >= since + 900_000);
    assert!(updated(&behind) > updated(&healthy));
    assert!(notifications.has_changed().unwrap());
    notifications.borrow_and_update();
    refuse(&door, "unavailable");
    driver.round().await;
    assert_eq!(head(&f, &binding).await, behind);
    assert!(!notifications.has_changed().unwrap());

    drop(driver);
    f.restart();
    let mut driver = drive(&f, &door);
    let mut notifications = f.runner.store.changes(key);
    refuse(&door, "unavailable");
    driver.round().await;
    assert_eq!(head(&f, &binding).await, behind);
    assert!(!notifications.has_changed().unwrap());

    refuse(&door, "lease_held_elsewhere");
    driver.round().await;
    let elsewhere = head(&f, &binding).await;
    assert_eq!(elsewhere["backup"]["state"], "elsewhere");
    assert_ne!(
        elsewhere["backup"]["since_ms"],
        behind["backup"]["since_ms"]
    );
    assert!(updated(&elsewhere) > updated(&behind));
    assert!(notifications.has_changed().unwrap());
    notifications.borrow_and_update();

    advance(300).await;
    refuse(&door, "container_handed_off");
    driver.round().await;
    let handed_off = head(&f, &binding).await;
    assert_eq!(handed_off["backup"]["state"], "elsewhere");
    assert_eq!(
        handed_off["backup"]["since_ms"],
        elsewhere["backup"]["since_ms"]
    );
    assert_eq!(
        handed_off["backup"]["causes"][0]["code"],
        "container_handed_off"
    );
    assert_eq!(handed_off["backup"]["causes"][0]["module"], "engram");
    assert!(updated(&handed_off) > updated(&elsewhere));
    assert!(notifications.has_changed().unwrap());
    notifications.borrow_and_update();

    advance(300).await;
    driver.settle().await;
    let recovered = head(&f, &binding).await;
    assert!(recovered.get("backup").is_none());
    assert!(updated(&recovered) > updated(&handed_off));
    assert!(notifications.has_changed().unwrap());
    for after in [&behind, &elsewhere, &handed_off, &recovered] {
        unchanged_history(&healthy, after);
    }
}

#[tokio::test(start_paused = true)]
async fn head_backup_wait_spans_two_restarts_unless_work_was_accepted() {
    for accept_in_between in [false, true] {
        let (mut f, binding, reference) = idle().await;
        let key = &reference.r#ref;
        let door = Arc::new(StandInDoor::uploading());
        let origin = tokio::time::Instant::now();
        let epoch = 5_000_000;
        let driver_at = |f: &Fixture| {
            let mut driver = drive(f, &door);
            driver.anchor_backup_clock(origin, epoch);
            driver
        };
        let mut driver = driver_at(&f);
        driver.settle().await;
        let healthy = head(&f, &binding).await;
        let notification = f.runner.store.changes(key);
        append(&f);
        advance(30).await;
        refuse(&door, "unavailable");
        driver.round().await;
        assert_eq!(head(&f, &binding).await, healthy);
        assert!(!notification.has_changed().unwrap());

        advance(14 * 60).await;
        drop(driver);
        f.restart();
        let mut driver = driver_at(&f);
        refuse(&door, "unavailable");
        driver.round().await;
        assert!(head(&f, &binding).await.get("backup").is_none());

        if accept_in_between {
            driver.settle().await;
            append(&f);
            advance(30).await;
            refuse(&door, "unavailable");
            driver.round().await;
        }

        advance(14 * 60).await;
        drop(driver);
        f.restart();
        let mut driver = driver_at(&f);
        refuse(&door, "unavailable");
        driver.round().await;
        let fresh = head(&f, &binding).await;
        if accept_in_between {
            assert!(
                fresh.get("backup").is_none(),
                "new work waited less than 15 minutes: {fresh}"
            );
        } else {
            assert_eq!(
                fresh["backup"]["state"], "behind",
                "two restarts erased the wait: {fresh}"
            );
            assert_eq!(fresh["backup"]["since_ms"], epoch + 30_000);
        }
        unchanged_history(&healthy, &fresh);
    }
}

#[tokio::test(start_paused = true)]
async fn head_backup_permanent_stop_survives_runner_restart() {
    let (mut f, binding, _) = idle().await;
    let door = Arc::new(StandInDoor::uploading());
    let mut first_driver = drive(&f, &door);
    refuse(&door, "record_too_large");
    first_driver.round().await;
    let stopped = head(&f, &binding).await;
    assert_eq!(stopped["backup"]["state"], "stopped");
    assert_eq!(stopped["backup"]["causes"][0]["code"], "record_too_large");
    advance(901).await;
    first_driver.round().await;
    assert_eq!(head(&f, &binding).await, stopped);
    assert_eq!(door.calls("session.admit"), 1);

    drop(first_driver);
    f.restart();
    assert!(head(&f, &binding).await.get("backup").is_none());
    let mut second_driver = drive(&f, &door);
    assert_eq!(head(&f, &binding).await, stopped);
    refuse(&door, "caller_forbidden");
    second_driver.round().await;
    let still_stopped = head(&f, &binding).await;
    assert_eq!(still_stopped["backup"]["state"], "stopped");
    assert_eq!(
        still_stopped["backup"]["since_ms"],
        stopped["backup"]["since_ms"]
    );
    assert_eq!(
        still_stopped["backup"]["causes"][0]["code"],
        "caller_forbidden"
    );
    assert!(updated(&still_stopped) > updated(&stopped));

    drop(second_driver);
    f.restart();
    drive(&f, &door).settle().await;
    let fine = head(&f, &binding).await;
    assert!(fine.get("backup").is_none());
    assert!(updated(&fine) > updated(&still_stopped));
    unchanged_history(&stopped, &fine);
}

/// What an app reads while a chat's new messages aren't backed up from this computer, for each
/// state and its end. Compared with the published set, or written into the folder that
/// `THALAMUS_HEAD_BACKUP_SAMPLES` names.
#[tokio::test(start_paused = true)]
async fn head_backup_samples_are_what_an_app_reads_in_each_state() {
    const EPOCH_MS: u64 = 1_798_800_000_000;
    const VECTORS: &str = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../thalamus-harness-module/test-vectors/thalamus-head-backup-v1"
    );
    let (mut f, binding, _) = idle().await;
    let door = Arc::new(StandInDoor::uploading());
    let origin = tokio::time::Instant::now();
    let driver_at = |f: &Fixture| {
        let mut driver = drive(f, &door);
        driver.anchor_backup_clock(origin, EPOCH_MS);
        driver
    };
    let mut samples = std::collections::BTreeMap::new();
    macro_rules! sample {
        ($name:literal) => {
            let mut head = head(&f, &binding).await;
            head["incarnation"] = json!("inc_00000000000000000000000000000001");
            let text = serde_json::to_string_pretty(&head).unwrap() + "\n";
            samples.insert(concat!($name, ".head.json"), text);
        };
    }
    let mut driver = driver_at(&f);
    driver.settle().await;
    sample!("01-backed-up");

    append(&f);
    advance(30).await;
    for seconds in [0, 900] {
        advance(seconds).await;
        refuse(&door, "unavailable");
        driver.round().await;
    }
    sample!("02-behind");
    driver.settle().await;
    sample!("03-backed-up-again");

    append(&f);
    advance(30).await;
    refuse(&door, "lease_held_elsewhere");
    driver.round().await;
    sample!("04-elsewhere");
    advance(300).await;
    refuse(&door, "container_handed_off");
    driver.round().await;
    sample!("05-elsewhere-for-another-cause");
    advance(300).await;
    driver.settle().await;
    sample!("06-backed-up-again");

    append(&f);
    advance(30).await;
    refuse(&door, "record_too_large");
    driver.round().await;
    sample!("07-stopped");
    // A refusal that doesn't end by itself is asked about again at the next start only.
    drop(driver);
    f.restart();
    driver_at(&f).settle().await;
    sample!("08-backed-up-again");

    if let Some(out) = std::env::var_os("THALAMUS_HEAD_BACKUP_SAMPLES") {
        for (name, text) in &samples {
            std::fs::write(std::path::Path::new(&out).join(name), text).unwrap();
        }
        return;
    }
    for (name, text) in &samples {
        let published = std::fs::read_to_string(std::path::Path::new(VECTORS).join(name)).unwrap();
        assert_eq!(&published, text, "{name}");
    }
}

#[tokio::test(start_paused = true)]
async fn head_backup_is_absent_during_a_move_and_when_the_chat_is_not_backed_up() {
    let (f, binding, reference) = idle_export().await;
    let key = &reference.r#ref;
    let door = Arc::new(StandInDoor::uploading());
    let mut driver = drive(&f, &door);
    driver.settle().await;
    set_move_fence(&f, key, true);
    append(&f);
    advance(30).await;
    refuse(&door, "container_handed_off");
    driver.round().await;
    assert_eq!(driver.stopped(key).unwrap().0, "container_handed_off");
    assert!(head(&f, &binding).await.get("backup").is_none());
    let rows = |key: &str| {
        f.store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT count(*) FROM harness_runner_head_backup WHERE session_ref=?1",
                    [key],
                    |r| r.get::<_, i64>(0),
                )
            })
            .unwrap()
    };
    assert_eq!(rows(key), 0);

    set_move_fence(&f, key, false);
    advance(30).await;
    driver.round().await;
    assert_eq!(head(&f, &binding).await["backup"]["state"], "elsewhere");
    assert_eq!(rows(key), 1);

    let mut record = f.runner.session(key).unwrap().unwrap();
    record.launch.agent = None;
    record.retention_policy = None;
    assert!(!agent_streams::backs_up(&record));
    f.runner
        .store
        .write(key, |tx| tx.put_session(&record, f.runner.now()))
        .unwrap();
    assert!(head(&f, &binding).await.get("backup").is_none());
}

/// Work that begins to wait is written down for the next start, but it's no news for a reader:
/// a later time would have every open app read the chat again.
#[tokio::test(start_paused = true)]
async fn head_backup_wait_alone_leaves_the_chats_time() {
    let (f, binding, _) = idle().await;
    let door = Arc::new(StandInDoor::uploading());
    let mut driver = drive(&f, &door);
    refuse(&door, "lease_held_elsewhere");
    driver.round().await;
    let elsewhere = head(&f, &binding).await;
    assert_eq!(elsewhere["backup"]["state"], "elsewhere");
    advance(600).await;
    driver.settle().await;
    let recovered = head(&f, &binding).await;
    assert!(recovered.get("backup").is_none(), "{recovered}");
    assert!(updated(&recovered) > updated(&elsewhere));

    append(&f);
    advance(30).await;
    refuse(&door, "unavailable");
    driver.round().await;
    let waits: bool = f
        .store
        .with_read(|conn| {
            conn.query_row(
                "SELECT waiting_since_ms IS NOT NULL FROM harness_runner_head_backup",
                [],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert!(waits);
    assert_eq!(head(&f, &binding).await, recovered);
}

#[tokio::test(start_paused = true)]
async fn head_backup_quiet_rounds_do_not_write() {
    let (f, binding, _) = idle().await;
    let door = Arc::new(StandInDoor::uploading());
    let mut driver = drive(&f, &door);
    driver.settle().await;
    let changes = || f.store.with_conn(|conn| Ok(conn.total_changes())).unwrap();
    let healthy = head(&f, &binding).await;
    let before = changes();
    for _ in 0..10_000 {
        assert!(!driver.round().await);
    }
    assert_eq!(changes(), before);
    assert_eq!(head(&f, &binding).await, healthy);

    append(&f);
    advance(30).await;
    refuse(&door, "record_too_large");
    driver.round().await;
    let stopped = head(&f, &binding).await;
    assert_eq!(stopped["backup"]["state"], "stopped");
    let before = changes();
    for _ in 0..10_000 {
        assert!(!driver.round().await);
    }
    assert_eq!(changes(), before);
    assert_eq!(head(&f, &binding).await, stopped);
}

#[tokio::test]
async fn head_backup_keeps_its_time_through_an_aborted_move() {
    let (f, binding, reference) = idle_export().await;
    let key = &reference.r#ref;
    let door = Arc::new(StandInDoor::uploading());
    let mut driver = drive(&f, &door);
    refuse(&door, "lease_held_elsewhere");
    driver.round().await;
    let held = head(&f, &binding).await;
    assert_eq!(held["backup"]["state"], "elsewhere");
    set_move_fence(&f, key, true);
    let moving = head(&f, &binding).await;
    assert!(moving.get("backup").is_none());
    assert_eq!(updated(&moving), updated(&held));
    set_move_fence(&f, key, false);
    let returned = head(&f, &binding).await;
    assert_eq!(returned["backup"], held["backup"]);
    assert_eq!(updated(&returned), updated(&held));
}

#[tokio::test]
async fn head_backup_does_not_hold_up_a_send() {
    let (f, binding, _) = idle().await;
    let door = Arc::new(StandInDoor::uploading());
    let mut driver = drive(&f, &door);
    refuse(&door, "record_too_large");
    driver.round().await;
    assert_eq!(head(&f, &binding).await["backup"]["state"], "stopped");
    let sent = Box::pin(f.call(&binding, ops::SESSION_SEND, send("Another turn", "another")))
        .await
        .unwrap();
    assert!(sent["run_id"].is_string(), "{sent}");
}
