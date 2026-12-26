use super::super::{
    claim, commit, destination_exists, file_digest, give_up, mark_prepared, request_digest,
    serve_from, stage_import, write_json, Claim, Destination, Digests, Install, Manifest, Prepared,
};
use super::{clean_committed, enqueue, prepared, Gate};
use crate::runner::stand_in::{fixture_for, Fixture};
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::json;
use std::{fs, path::Path, sync::atomic::Ordering};

const FIRST: &str = "00000000-0000-4000-8000-000000000001";

fn rig() -> Fixture {
    let f = fixture_for("pi");
    set_root(&f);
    f
}

fn set_root(f: &Fixture) {
    f.runner.set_harness_move_root(f._dir.path().to_owned());
}

fn direct_request() -> Install {
    serde_json::from_value(json!({
        "request_key": "install-first", "import_id": "test-import", "tag_floor": 41,
        "source": {"harness": "pi", "session": FIRST}
    }))
    .unwrap()
}

/// Stop the real commit path just after the transaction and before any cleanup.
fn commit_direct(f: &Fixture) -> (String, Destination) {
    let request = direct_request();
    let digest = request_digest(&request).unwrap();
    let dest = Destination::new(f._dir.path(), &request, &digest, 0);
    let _gate = Gate::take(&f.runner, dest.harness, FIRST).unwrap();
    let state = f
        .store
        .with_conn_fenced(|tx| claim(tx, &request, &dest, &digest, f.runner.now()))
        .unwrap();
    assert!(matches!(state, Claim::NewOrClaimed));
    keep_image(&dest.staging);
    fs::write(dest.list(), b"list").unwrap();
    fs::write(dest.entries(), b"entries").unwrap();
    let prepared = Prepared {
        manifest: Manifest {
            folder: "/work".into(),
            list_bytes: 4,
            ranges: Vec::new(),
            opencode_marker: None,
        },
        digests: Digests {
            image: "image".into(),
            list: "list".into(),
            entries: "entries".into(),
            ranges: "ranges".into(),
        },
    };
    mark_prepared(&f.runner, &request, &prepared.digests, &json!({})).unwrap();
    commit(&f.runner, &request, &dest, &digest, &prepared).unwrap();
    (digest, dest)
}

fn keep_image(staging: &Path) {
    fs::create_dir_all(staging).unwrap();
    fs::write(staging.join("image"), b"private image").unwrap();
}

fn retry_at(f: &Fixture, digest: &str) -> Option<i64> {
    f.store
        .with_read(|conn| {
            conn.query_row(
                "SELECT retry_at_ms FROM thalamus_import_pending_cleanup WHERE digest=?1",
                [digest],
                |row| row.get(0),
            )
            .optional()
        })
        .unwrap()
}

fn prepare_direct(f: &Fixture, request: &Install) -> (String, Destination) {
    let digest = request_digest(request).unwrap();
    let dest = Destination::new(f._dir.path(), request, &digest, 0);
    let state = f
        .store
        .with_conn_fenced(|tx| claim(tx, request, &dest, &digest, f.runner.now()))
        .unwrap();
    assert!(matches!(state, Claim::NewOrClaimed));
    keep_image(&dest.staging);
    let (list_bytes, list) = write_json(&dest.staging.join("list.json"), &json!([])).unwrap();
    let (_, entries) = write_json(&dest.staging.join("entries.json"), &json!([])).unwrap();
    let (_, ranges) = write_json(
        &dest.staging.join("ranges.json"),
        &Manifest {
            folder: "/work".into(),
            list_bytes,
            ranges: Vec::new(),
            opencode_marker: None,
        },
    )
    .unwrap();
    let digests = Digests {
        image: file_digest(&dest.image()).unwrap().0,
        list,
        entries,
        ranges,
    };
    mark_prepared(&f.runner, request, &digests, &json!({})).unwrap();
    (digest, dest)
}

#[tokio::test]
async fn import_cleanup_direct_refusal_keeps_prepared_staging_when_receipt_aborts() {
    let f = rig();
    let (digest, dest) = prepare_direct(&f, &direct_request());
    f.runner
        .store
        .write("", |tx| {
            stage_import(
                tx.tx,
                &dest.reference,
                dest.harness,
                &dest.route,
                f.runner.now(),
            )
            .expect("occupy the synthetic destination");
            tx.tx.execute_batch(
                "CREATE TRIGGER reject_receipt BEFORE INSERT ON thalamus_import_receipt
                 WHEN NEW.op='import.install'
                 BEGIN SELECT RAISE(ABORT,'fixture rejects the install receipt'); END;",
            )
        })
        .unwrap();

    let attempt = || {
        serve_from(
            &f.runner,
            direct_request(),
            None,
            f.runner.move_hosts.clone(),
            || panic!("a retry must use the prepared snapshot"),
        )
    };
    assert_eq!(attempt().await.unwrap_err().code, "unavailable");
    assert!(
        dest.staging.join("ranges.json").is_file(),
        "the failed refusal transaction must preserve the prepared manifest"
    );
    assert_eq!(retry_at(&f, &digest), None);

    f.store
        .with_conn_fenced(|tx| tx.execute_batch("DROP TRIGGER reject_receipt"))
        .unwrap();
    assert_eq!(attempt().await, Err(destination_exists()));
    assert!(!dest.staging.exists());
    assert_eq!(attempt().await, Err(destination_exists()));
}

#[tokio::test]
async fn import_cleanup_direct_refusal_survives_failed_removal_and_restart() {
    let mut f = rig();
    let request = direct_request();
    let (digest, dest) = prepare_direct(&f, &request);
    let saved = f._dir.path().join("saved-staging");
    fs::rename(&dest.staging, &saved).unwrap();
    // A regular file blocks directory removal regardless of the test process's permissions.
    fs::write(&dest.staging, b"not a directory").unwrap();
    let gate = Gate::take(&f.runner, dest.harness, FIRST).unwrap();
    let refusal = destination_exists();
    assert_eq!(
        give_up(&f.runner, &request, &dest, &digest, gate, refusal.clone()).await,
        Err(refusal.clone()),
        "removal failure must not mask a committed refusal"
    );
    let delay = prepared::CLEANUP_EVERY.as_millis() as u64;
    assert_eq!(retry_at(&f, &digest), Some((f.runner.now() + delay) as i64));
    assert!(dest.staging.is_file());

    f.restart();
    set_root(&f);
    fs::remove_file(&dest.staging).unwrap();
    fs::rename(&saved, &dest.staging).unwrap();
    f.clock.fetch_add(delay, Ordering::SeqCst);
    assert_eq!(f.runner.clean_import_preparations().await, 1);
    assert!(!dest.staging.exists());
    assert_eq!(retry_at(&f, &digest), None);
    let replay = serve_from(
        &f.runner,
        request,
        None,
        f.runner.move_hosts.clone(),
        || panic!("replay must not prepare another snapshot"),
    )
    .await;
    assert_eq!(replay, Err(refusal));
}

#[tokio::test]
async fn import_cleanup_direct_retries_failed_removal_after_restart() {
    let mut f = rig();
    let (digest, dest) = commit_direct(&f);
    // A plain file at the staging path fails folder removal even as root.
    fs::remove_dir_all(&dest.staging).unwrap();
    fs::write(&dest.staging, b"not a directory").unwrap();
    let gate = Gate::take(&f.runner, dest.harness, FIRST).unwrap();
    assert!(
        !clean_committed(&f.runner, f._dir.path(), gate, &digest, dest.harness, FIRST)
            .await
            .unwrap()
    );
    let delay = prepared::CLEANUP_EVERY.as_millis() as u64;
    assert_eq!(retry_at(&f, &digest), Some((f.runner.now() + delay) as i64));
    assert!(dest.staging.is_file());

    f.restart();
    set_root(&f);
    fs::remove_file(&dest.staging).unwrap();
    keep_image(&dest.staging);
    assert_eq!(f.runner.clean_import_preparations().await, 0);
    assert!(dest.image().is_file());
    f.clock.fetch_add(delay, Ordering::SeqCst);
    assert_eq!(f.runner.clean_import_preparations().await, 1);
    assert!(!dest.staging.exists());
    assert_eq!(retry_at(&f, &digest), None);
    assert_eq!(f.runner.clean_import_preparations().await, 0);
}

#[tokio::test]
async fn import_cleanup_direct_recovers_a_commit_interrupted_before_removal() {
    let mut f = rig();
    let (digest, dest) = commit_direct(&f);
    let gate = Gate::take(&f.runner, dest.harness, FIRST).unwrap();
    assert_eq!(f.runner.clean_import_preparations().await, 0);
    assert!(dest.image().is_file());
    drop(gate);

    f.restart();
    set_root(&f);
    assert_eq!(f.runner.clean_import_preparations().await, 1);
    assert!(!dest.staging.exists());
    assert_eq!(retry_at(&f, &digest), None);
    assert_eq!(fs::read(dest.list()).unwrap(), b"list");
    assert_eq!(fs::read(dest.entries()).unwrap(), b"entries");
}

fn seed_claim(conn: &Connection, digest: &str, session: &str, phase: &str) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO thalamus_import_claim (harness, session, request_key, request_digest,
             session_ref_new, phase, image_sha256, list_sha256, entries_sha256, ranges_sha256, fingerprint)
         VALUES ('pi',?1,?1,?2,'ref-' || ?1,?3,'image','list','entries','ranges','{}')",
        params![session, digest, phase],
    )?;
    Ok(())
}

#[tokio::test]
async fn import_cleanup_direct_only_removes_staging_of_its_installed_claim() {
    let f = rig();
    let (_, committed) = commit_direct(&f);
    let staging = committed.staging.parent().unwrap();
    let checked_id = format!("prep_{}", "f".repeat(64));
    let cases = [
        ("a".repeat(64), "no-claim", None),
        ("b".repeat(64), "in-flight", Some("prepared")),
        ("c".repeat(64), "claimed", Some("claimed")),
        ("d".repeat(64), "wrong-source", None),
        ("e".repeat(64), "wrong-digest", None),
        ("f".repeat(64), "checked", Some("installed")),
        (checked_id.clone(), "prep-id", Some("installed")),
        ("A".repeat(64), "uppercase", Some("installed")),
        ("../outside".to_owned(), "non-staging", Some("installed")),
    ];
    let unqueued = staging.join("0".repeat(64));
    keep_image(&unqueued);
    for (digest, _, _) in &cases {
        keep_image(&staging.join(digest));
    }
    f.store
        .with_conn_fenced(|tx| {
            for (digest, session, phase) in &cases {
                if let Some(phase) = phase {
                    seed_claim(tx, digest, session, phase)?;
                }
                enqueue(tx, digest, "pi", session, f.runner.now())?;
            }
            seed_claim(tx, &"d".repeat(64), "other-source", "installed")?;
            seed_claim(tx, &"1".repeat(64), "wrong-digest", "installed")?;
            tx.execute(
                "INSERT INTO thalamus_import_preparation (prepare_id, request_key, request_digest,
                     import_id, harness, session, tag_floor, state, released, cleaned, expires_at_ms,
                     image_sha256, list_sha256, entries_sha256, ranges_sha256, fingerprint, install_key)
                 VALUES (?1,'prepare-key','digest','import','pi','checked',41,'claimed',1,1,0,
                         'image','list','entries','ranges','{}','checked')",
                [&checked_id],
            )?;
            Ok(())
        })
        .unwrap();

    assert_eq!(f.runner.clean_import_preparations().await, 1);
    assert!(!committed.staging.exists());
    assert!(unqueued.join("image").is_file());
    for (digest, session, _) in cases {
        assert!(staging.join(digest).join("image").is_file(), "{session}");
    }
}

#[tokio::test]
async fn import_cleanup_requires_the_original_refusal_receipt_and_no_digest_owner() {
    let f = rig();
    let staging = f._dir.path().join("imports/staging");
    let refusal =
        serde_json::to_string(&Err::<serde_json::Value, _>(destination_exists())).unwrap();
    let cases = [
        ('a', "matched"),
        ('b', "wrong-key"),
        ('c', "wrong-operation"),
        ('d', "wrong-digest"),
        ('e', "wrong-code"),
        ('f', "invalid-reply"),
        ('0', "live-owner"),
        ('1', "installed-owner"),
    ];
    f.store
        .with_conn_fenced(|tx| {
            for (digit, key) in cases {
                let digest = digit.to_string().repeat(64);
                let mut receipt = ("import.install", key, digest.as_str(), refusal.as_str());
                match key {
                    "wrong-key" => receipt.1 = "another-key",
                    "wrong-operation" => receipt.0 = "import.prepare",
                    "wrong-digest" => receipt.2 = "other",
                    "wrong-code" => {
                        receipt.3 = r#"{"Err":{"code":"unavailable","message":"unavailable"}}"#
                    }
                    "invalid-reply" => receipt.3 = r#"{"Err":{"code":"already_installed"}}"#,
                    _ => (),
                }
                keep_image(&staging.join(&digest));
                tx.execute(
                    "INSERT INTO thalamus_import_pending_cleanup
                         (digest, harness, session, retry_at_ms, refusal_key)
                     VALUES (?1,'pi',?2,0,?2)",
                    params![digest, key],
                )?;
                tx.execute(
                    "INSERT INTO thalamus_import_receipt VALUES (?1,?2,?3,?4)",
                    params![receipt.0, receipt.1, receipt.2, receipt.3],
                )?;
            }
            seed_claim(tx, &"0".repeat(64), "other-source", "prepared")?;
            seed_claim(tx, &"1".repeat(64), "installed-owner", "installed")?;
            Ok(())
        })
        .unwrap();

    assert_eq!(f.runner.clean_import_preparations().await, 1);
    assert!(!staging.join("a".repeat(64)).exists());
    for (digit, key) in &cases[1..] {
        assert!(
            staging
                .join(digit.to_string().repeat(64))
                .join("image")
                .is_file(),
            "{key}"
        );
    }
}

#[cfg(unix)]
#[tokio::test]
async fn import_cleanup_direct_leaves_a_redirected_staging_tree_alone() {
    let f = rig();
    let (digest, dest) = commit_direct(&f);
    let staging = dest.staging.parent().unwrap();
    let outside = f._dir.path().join("outside");
    fs::rename(staging, &outside).unwrap();
    std::os::unix::fs::symlink(&outside, staging).unwrap();

    assert_eq!(f.runner.clean_import_preparations().await, 0);
    assert!(retry_at(&f, &digest).unwrap() > f.runner.now() as i64);
    assert!(outside.join(digest).join("image").is_file());
}

#[cfg(unix)]
#[tokio::test]
async fn import_cleanup_prepared_retries_a_redirected_staging_tree() {
    let f = rig();
    let id = format!("prep_{}", "a".repeat(64));
    f.store
        .with_conn_fenced(|tx| {
            tx.execute(
                "INSERT INTO thalamus_import_preparation (prepare_id, request_key, request_digest,
                     import_id, harness, session, tag_floor, state, ended)
                 VALUES (?1,'prepare-key','digest','import','pi',?2,41,'gone','abandoned')",
                params![id, FIRST],
            )
        })
        .unwrap();
    let cleanup_status = || -> (bool, i64) {
        f.store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT cleaned, retry_at_ms FROM thalamus_import_preparation WHERE prepare_id=?1",
                    [&id],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
            })
            .unwrap()
    };

    let staging = f._dir.path().join("imports").join("staging");
    let outside = f._dir.path().join("outside");
    let outside_image = outside.join(&id).join("image");
    keep_image(&staging.join(&id));
    fs::rename(&staging, &outside).unwrap();
    std::os::unix::fs::symlink(&outside, &staging).unwrap();

    let cleaned = f.runner.clean_import_preparations().await;
    assert!(
        outside_image.is_file(),
        "cleanup removed the redirected image"
    );
    assert_eq!(cleaned, 0);
    let delay = prepared::CLEANUP_EVERY.as_millis() as u64;
    let retry_at = (f.runner.now() + delay) as i64;
    assert_eq!(cleanup_status(), (false, retry_at));

    fs::remove_file(&staging).unwrap();
    assert_eq!(f.runner.clean_import_preparations().await, 0);
    assert_eq!(cleanup_status(), (false, retry_at));
    f.clock.fetch_add(delay, Ordering::SeqCst);
    assert_eq!(f.runner.clean_import_preparations().await, 1);
    assert!(cleanup_status().0);
    assert!(outside_image.is_file());
}

#[test]
fn import_cleanup_direct_seeds_only_legacy_commits_with_matching_success_receipts() {
    use super::super::super::store::{MIGRATIONS, PREPARE_MIGRATIONS};

    let conn = Connection::open_in_memory().unwrap();
    conn.execute_batch(MIGRATIONS[0].statements).unwrap();
    let cases = [
        ('a', "matched", "installed"),
        ('b', "missing", "installed"),
        ('c', "refused", "installed"),
        ('d', "wrong-digest", "installed"),
        ('e', "wrong-destination", "installed"),
        ('f', "in-flight", "prepared"),
        ('0', "unreadable", "installed"),
        ('A', "invalid-digest", "installed"),
    ];
    for (digit, session, phase) in cases {
        let digest = digit.to_string().repeat(64);
        seed_claim(&conn, &digest, session, phase).unwrap();
        let reference = format!("ref-{session}");
        let list = format!("imp_{digest}");
        conn.execute(
            "INSERT INTO thalamus_import_installed (session_ref_new, harness, session, native_session,
                folder, list_id, list_path, entries_path, bytes, sha256, tag_floor, installed_at_ms)
             VALUES (?1,'pi',?2,?2,'/work',?3,'list','entries',4,'list',41,1000)",
            params![reference, session, list],
        )
        .unwrap();
        if session == "missing" {
            continue;
        }
        let mut reply = json!({"Ok":{"installed":{
            "session_ref_new":reference,"native_session":session,"harness":"pi","list":{"id":list}
        }}});
        if session == "wrong-destination" {
            reply["Ok"]["installed"]["session_ref_new"] = json!("ref-other");
        }
        let reply = match session {
            "refused" => json!({"Err":{"code":"unavailable"}}).to_string(),
            "unreadable" => "{invalid json".to_owned(),
            _ => reply.to_string(),
        };
        let receipt_digest = if session == "wrong-digest" {
            "other"
        } else {
            &digest
        };
        conn.execute(
            "INSERT INTO thalamus_import_receipt VALUES ('import.install',?1,?2,?3)",
            params![session, receipt_digest, reply],
        )
        .unwrap();
    }
    conn.execute_batch(PREPARE_MIGRATIONS[0].statements)
        .unwrap();
    let mut query = conn
        .prepare(
            "SELECT digest, harness, session, retry_at_ms FROM thalamus_import_pending_cleanup",
        )
        .unwrap();
    let pending = query
        .query_map([], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<(String, String, String, i64)>>>()
        .unwrap();
    assert_eq!(
        pending,
        [("a".repeat(64), "pi".into(), "matched".into(), 1000)]
    );
}
