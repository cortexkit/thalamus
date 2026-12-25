use crate::runner::billing::declared_part;
use crate::runner::billing::Billing;
use crate::runner::billing::ForkItem;
use crate::runner::billing::SHARED_STORE;
use crate::runner::host::ServerRole;
use crate::runner::store::harness_content::ContentLocator;
use crate::runner::SessionRecord;
use crate::runner::HOST_START_EXTENSION;
use crate::runner::{
    stand_in::{fixture, owner, Fixture},
    tests::send,
};
use crate::sqlite_integer::sql_i64;
use serde_json::json;
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use subc_protocol::Principal;

fn billing(f: &Fixture) -> Arc<Billing> {
    f.runner.billing.read().unwrap().as_ref().unwrap().clone()
}

fn enable(f: &Fixture) {
    std::fs::create_dir_all(f._dir.path().join(SHARED_STORE)).unwrap();
    f.runner.enable_billing(f._dir.path(), None).unwrap();
}

fn bytes(f: &Fixture) -> Vec<u8> {
    std::fs::read(f._dir.path().join("opencode-sessions/roots.json")).unwrap()
}

fn shared(f: &Fixture) -> Value {
    serde_json::from_slice::<Value>(&bytes(f)).unwrap()["roots"][0]["sessions"].clone()
}

async fn seed(f: &Fixture) -> SessionRecord {
    f.call(&owner(), "session.send", send("first", "first"))
        .await
        .unwrap();
    f.handover_finished(&owner().session_ref().unwrap()).await;
    f.observe(&owner().session_ref().unwrap()).await;
    f.runner
        .session(&owner().session_ref().unwrap())
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn an_unchanged_send_does_zero_publish_reads() {
    let f = fixture();
    enable(&f);
    seed(&f).await;
    let billing = billing(&f);
    billing.publish_reads.store(0, Ordering::SeqCst);
    f.call(&owner(), "session.send", send("second", "second"))
        .await
        .unwrap();
    assert_eq!(billing.publish_reads.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_creating_send_declares_its_native_handle_before_returning() {
    let f = fixture();
    enable(&f);
    let session = seed(&f).await;
    assert_eq!(shared(&f)[0]["session"], session.host.unwrap().native_id.0);
    assert_eq!(shared(&f)[0]["session_ref"], owner().session_ref().unwrap());
    assert_eq!(shared(&f)[0]["owner_principal"], "prefrontal-core");
}

#[tokio::test]
async fn adoption_publishes_only_when_it_changes_the_declared_owner() {
    let f = fixture();
    enable(&f);
    let plan = crate::runner::tests::worker_plan();
    f.call(&owner(), HOST_START_EXTENSION, json!({"send_id": "start", "plan": plan, "model": {"provider": "anthropic", "model": "claude-opus-5"}})).await.unwrap();
    assert_eq!(shared(&f)[0]["owner_principal"], "prefrontal-core");
    let adopter = crate::runner::stand_in::binding_as("aft");
    let request = json!({"send_id": "adopt", "plan": plan});
    billing(&f).publish_reads.store(0, Ordering::SeqCst);
    f.call(&adopter, "session.adopt", request.clone())
        .await
        .unwrap();
    assert_eq!(billing(&f).publish_reads.load(Ordering::SeqCst), 1);
    assert_eq!(shared(&f)[0]["owner_principal"], "aft");
    billing(&f).publish_reads.store(0, Ordering::SeqCst);
    f.call(&adopter, "session.adopt", request).await.unwrap();
    assert_eq!(billing(&f).publish_reads.load(Ordering::SeqCst), 0);
    f.call(
        &adopter,
        "session.adopt",
        json!({"send_id": "adopt-again", "plan": plan}),
    )
    .await
    .unwrap();
    assert_eq!(billing(&f).publish_reads.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn an_unchanged_publication_does_not_replace_the_file() {
    let f = fixture();
    enable(&f);
    seed(&f).await;
    let path = f._dir.path().join("opencode-sessions/roots.json");
    let file = std::fs::File::open(&path).unwrap();
    let identity = thalamus_harness::files::identity(&file).unwrap();
    f.runner.publish_billing(None).unwrap();
    assert_eq!(
        thalamus_harness::files::identity(&std::fs::File::open(path).unwrap()).unwrap(),
        identity
    );
}

#[tokio::test]
async fn a_superseded_instance_cannot_replace_the_roots_file() {
    let f = fixture();
    enable(&f);
    seed(&f).await;
    let before = bytes(&f);
    let newer = rusqlite::Connection::open(f._dir.path().join("store.db")).unwrap();
    newer.execute_batch("CREATE TABLE IF NOT EXISTS cortexkit_fence (id INTEGER PRIMARY KEY CHECK (id=0), epoch INTEGER NOT NULL)").unwrap();
    newer.execute("INSERT INTO cortexkit_fence VALUES (0, ?1) ON CONFLICT(id) DO UPDATE SET epoch=excluded.epoch", [f.store.epoch() as i64 + 1]).unwrap();
    let refused = f
        .runner
        .publish_billing(Some(&owner().session_ref().unwrap()))
        .unwrap_err();
    assert!(
        refused.to_string().contains("fenced write rejected"),
        "{refused}"
    );
    assert_eq!(bytes(&f), before);
}

#[tokio::test]
async fn racing_publications_finish_with_the_newer_snapshot() {
    let f = fixture();
    enable(&f);
    let mut session = seed(&f).await;
    let (read, has_read) = std::sync::mpsc::channel();
    let (release, resume) = std::sync::mpsc::channel();
    *billing(&f).after_read.lock().unwrap() = Some(Box::new(move || {
        read.send(()).unwrap();
        resume.recv().unwrap();
    }));
    std::thread::scope(|scope| {
        let first = scope.spawn(|| f.runner.publish_billing(None).unwrap());
        has_read.recv().unwrap();
        // A publication paused after its snapshot must not occupy the store writer.
        session.host.as_mut().unwrap().native_id.0 = "newer-native".into();
        f.runner
            .store
            .write(&owner().session_ref().unwrap(), |tx| {
                tx.put_session(&session, f.runner.now())
            })
            .unwrap();
        let (started, starting) = std::sync::mpsc::channel();
        let runner = &f.runner;
        let second = scope.spawn(move || {
            started.send(()).unwrap();
            runner.publish_billing(None).unwrap()
        });
        starting.recv().unwrap();
        release.send(()).unwrap();
        first.join().unwrap();
        second.join().unwrap();
    });
    assert_eq!(shared(&f)[0]["session"], "newer-native");
}

#[tokio::test]
#[ignore = "measurement: run alone with --ignored --nocapture on Linux"]
async fn writer_hold_for_900_sessions() {
    let f = fixture();
    enable(&f);
    let mut session = seed(&f).await;
    let mut frozen = (*session.frozen).clone();
    frozen.insert("billing_padding".into(), json!(""));
    session.frozen = frozen.clone().into();
    let size = serde_json::to_vec(&session).unwrap().len();
    frozen.insert(
        "billing_padding".into(),
        json!("x".repeat(14_000usize.saturating_sub(size))),
    );
    session.frozen = frozen.into();
    let record = serde_json::to_string(&session).unwrap();
    f.store.with_conn_fenced(|tx| {
        tx.execute("DELETE FROM harness_runner_session", [])?;
        for i in 0..900 {
            tx.execute("INSERT INTO harness_runner_session(session_ref, record, updated_at) VALUES (?1, ?2, ?3)", rusqlite::params![format!("s{i:04}"), record, sql_i64(f.runner.now())?])?;
        }
        Ok(())
    }).unwrap();
    *billing(&f).writer_hold.lock().unwrap() = Duration::ZERO;
    f.runner.publish_billing(None).unwrap();
    println!(
        "billing publish: sessions=900 bytes_per_record={} writer_hold_us={}",
        record.len(),
        billing(&f).writer_hold.lock().unwrap().as_micros()
    );
}

#[tokio::test]
async fn a_send_relaunching_the_same_declared_handle_does_zero_publish_reads() {
    let f = fixture();
    enable(&f);
    let before = seed(&f).await;
    f.host.answer(&f.host.only(), "answer");
    let reference = owner().session_ref().unwrap();
    f.observe(&reference).await;
    f.clock.fetch_add(10 * 60_000, Ordering::SeqCst);
    let mut guard = Some(f.runner.lock(&reference).await);
    f.runner.park_if_idle(&reference, &mut guard).await.unwrap();
    drop(guard);
    assert!(f.runner.session(&reference).unwrap().unwrap().parked);
    let launches = f.host.launches.lock().unwrap().len();
    billing(&f).publish_reads.store(0, Ordering::SeqCst);
    f.call(&owner(), "session.send", send("again", "again"))
        .await
        .unwrap();
    let after = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(f.host.launches.lock().unwrap().len(), launches + 1);
    assert_eq!(declared_part(&before), declared_part(&after));
    assert_eq!(billing(&f).publish_reads.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_send_relaunching_without_a_handle_publishes_the_appearing_native_id() {
    let f = fixture();
    enable(&f);
    seed(&f).await;
    f.host.answer(&f.host.only(), "answer");
    let reference = owner().session_ref().unwrap();
    f.observe(&reference).await;
    let mut session = f.runner.session(&reference).unwrap().unwrap();
    // The state a session is left in when its host was stopped to apply a changed plan
    // and could not be started again: parked, with no host handle. The next send starts
    // the host, and the handle it gets is what the declaration must then name. The
    // launch names no native id either: a known one keeps the declaration naming it
    // while the session has no handle, so nothing would appear to publish.
    session.host = None;
    session.launch.native_id = None;
    session.parked = true;
    f.host.forget();
    f.runner
        .store
        .write(&reference, |tx| tx.put_session(&session, f.runner.now()))
        .unwrap();
    billing(&f).publish_reads.store(0, Ordering::SeqCst);
    f.call(&owner(), "session.send", send("retry", "retry"))
        .await
        .unwrap();
    let after = f.runner.session(&reference).unwrap().unwrap();
    assert_ne!(declared_part(&session), declared_part(&after));
    assert_eq!(billing(&f).publish_reads.load(Ordering::SeqCst), 1);
    assert_eq!(shared(&f)[0]["session"], after.host.unwrap().native_id.0);
}

#[tokio::test]
async fn a_non_send_read_relaunching_without_a_handle_publishes() {
    let f = fixture();
    enable(&f);
    seed(&f).await;
    f.host.answer(&f.host.only(), "answer");
    let reference = owner().session_ref().unwrap();
    f.observe(&reference).await;
    let mut session = f.runner.session(&reference).unwrap().unwrap();
    session.host = None;
    session.launch.native_id = None;
    session.parked = true;
    f.host.forget();
    f.runner
        .store
        .write(&reference, |tx| tx.put_session(&session, f.runner.now()))
        .unwrap();
    billing(&f).publish_reads.store(0, Ordering::SeqCst);
    f.call(&owner(), "session.head", json!({})).await.unwrap();
    let after = f.runner.session(&reference).unwrap().unwrap();
    assert_ne!(declared_part(&session), declared_part(&after));
    assert_eq!(billing(&f).publish_reads.load(Ordering::SeqCst), 1);
    assert_eq!(shared(&f)[0]["session"], after.host.unwrap().native_id.0);
}

#[tokio::test]
async fn roots_bytes_are_pinned_in_both_session_orders() {
    let f = fixture();
    let template = seed(&f).await;
    for name in [
        "opencode-sessions/launch-worker/data/opencode",
        "launch-head-a/data/opencode",
        SHARED_STORE,
    ] {
        std::fs::create_dir_all(f._dir.path().join(name)).unwrap();
    }
    let mut a = template.clone();
    a.host.as_mut().unwrap().native_id.0 = "ses_a".into();
    let mut b = template.clone();
    b.host.as_mut().unwrap().native_id.0 = "ses_b".into();
    b.head = true;
    let mut folder = template.clone();
    folder.harness = "legacy".into();
    folder.host.as_mut().unwrap().host.id.0 = "launch-worker".into();
    let mut head = folder.clone();
    head.host.as_mut().unwrap().host.id.0 = "launch-head-a".into();
    let sessions = vec![
        ("a".into(), a),
        ("b".into(), b),
        ("f".into(), folder),
        ("h".into(), head),
    ];
    for reverse in [false, true] {
        let billing = Billing::open(f._dir.path(), None).unwrap();
        let mut sessions = sessions.clone();
        if reverse {
            sessions.reverse();
        }
        let forks = vec![ForkItem {
            child: "ses_d".into(),
            fork_id: "d".into(),
            owner_principal: "fork-owner".into(),
            finished: true,
            parent: "a".into(),
            content: None,
        }];
        let copies = vec![crate::runner::store::scenario_copies::Copy {
            native: "ses_c".into(),
            session_ref: "c".into(),
            imported_through_seq: 9,
            copied_at_ms: 1,
            caller_principal: Principal::Direct,
            content: None,
        }];
        assert_eq!(
            billing
                .publish(
                    || Ok((
                        sessions,
                        forks,
                        copies,
                        BTreeMap::new(),
                        BTreeMap::new(),
                        Default::default()
                    )),
                    |temporary| {
                        std::fs::rename(temporary, billing.directory.join("roots.json"))?;
                        Ok(())
                    },
                    Some("a"),
                    None,
                    &|| 1234,
                )
                .unwrap(),
            Some(1234)
        );
        let root = serde_json::to_string(&f._dir.path().canonicalize().unwrap()).unwrap();
        let normalized = String::from_utf8(bytes(&f))
            .unwrap()
            .replace(root.trim_matches('"'), "$ROOT");
        let expected = r#"{"version":1,"roots":[{"path":"$ROOT/launch-head-a/data/opencode","session_ref":"h","owner_principal":"prefrontal-core","state":"active","done_at_ms":null},{"path":"$ROOT/opencode-sessions/launch-worker/data/opencode","session_ref":"f","owner_principal":"prefrontal-core","state":"active","done_at_ms":null},{"path":"$ROOT/opencode2-server/data/opencode","kind":"shared","sessions":[{"session":"ses_a","session_ref":"a","owner_principal":"prefrontal-core","state":"done","done_at_ms":1234},{"session":"ses_b","session_ref":"b","owner_principal":"prefrontal-core","state":"active","done_at_ms":null},{"session":"ses_c","session_ref":"c","owner_principal":"thalamus-harness","state":"active","done_at_ms":null,"imported_through_seq":9},{"session":"ses_d","session_ref":"d","owner_principal":"fork-owner","state":"done","done_at_ms":1234}]}]}"#;
        #[cfg(windows)]
        let expected = expected.replace('/', r"\\");
        assert_eq!(normalized, expected);
    }
}

#[tokio::test]
async fn two_shared_stores_match_the_astrocyte_sample() {
    let f = fixture();
    let template = seed(&f).await;
    let root = f._dir.path().canonicalize().unwrap();
    let session = |role: ServerRole, native: &str| {
        let server = root.join(role.handle_id());
        std::fs::create_dir_all(server.join("data/opencode")).unwrap();
        let mut session = template.clone();
        session.host.as_mut().unwrap().native_id.0 = native.into();
        session.content = Some(ContentLocator::Opencode2 {
            session: native.into(),
            server: server.to_str().unwrap().into(),
        });
        session
    };
    let sessions = vec![
        (
            "workers-fixture".into(),
            session(ServerRole::Workers, "ses_fixture_workers"),
        ),
        (
            "heads-fixture".into(),
            session(ServerRole::Heads, "ses_fixture_heads"),
        ),
    ];
    let billing = Billing::open(&root, None).unwrap();
    assert_eq!(
        billing
            .publish(
                || Ok((
                    sessions,
                    vec![],
                    vec![],
                    BTreeMap::new(),
                    BTreeMap::new(),
                    Default::default()
                )),
                |temporary| {
                    std::fs::rename(temporary, billing.directory.join("roots.json"))?;
                    Ok(())
                },
                Some("workers-fixture"),
                None,
                &|| 1234,
            )
            .unwrap(),
        Some(1234)
    );
    let sample = include_str!(
        "../../../../thalamus-harness-module/src/opencode2/testdata/two-shared-billing-roots.json"
    )
    .trim_end();
    let json_path = serde_json::to_string(&root).unwrap();
    let recorded = String::from_utf8(bytes(&f))
        .unwrap()
        .replace(json_path.trim_matches('"'), "/example/thalamus");
    #[cfg(windows)]
    let recorded = recorded.replace(r"\\", "/");
    assert_eq!(recorded, sample);
}

#[tokio::test]
async fn a_session_published_done_is_checked_without_reading_every_record_again() {
    let f = fixture();
    enable(&f);
    seed(&f).await;
    let reference = owner().session_ref().unwrap();
    let role = crate::opencode2::ServerRole::Heads;
    f.runner
        .billing_permits_shared_retirement(&reference, role)
        .await
        .unwrap();
    let done_at = shared(&f)[0]["done_at_ms"].clone();
    assert!(done_at.is_u64(), "{done_at}");
    billing(&f).publish_reads.store(0, Ordering::SeqCst);
    for _ in 0..3 {
        f.runner
            .billing_permits_shared_retirement(&reference, role)
            .await
            .unwrap();
    }
    assert_eq!(billing(&f).publish_reads.load(Ordering::SeqCst), 0);
    assert_eq!(shared(&f)[0]["done_at_ms"], done_at);
}
