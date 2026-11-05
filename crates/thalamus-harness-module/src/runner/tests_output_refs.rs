//! Durable references use the writing step's numbers, not a reader's current view.
use super::*;
use cortexkit_role_llm_runner::output_refs as wire;

async fn setup() -> (Fixture, SessionRecord) {
    let f = fixture();
    f.call(&owner(), "session.send", send("input", "start"))
        .await
        .unwrap();
    let key = owner().session_ref().unwrap();
    let mut session = f.runner.session(&key).unwrap().unwrap();
    session.render_tags = true;
    f.runner
        .store
        .write(&key, |tx| tx.put_session(&session, 1_000_000))
        .unwrap();
    (f, session)
}

#[tokio::test]
async fn a_held_snapshot_keeps_its_call_key_and_placeholder() {
    let (f, _) = setup().await;
    let target = wire::Target::text("0", b"held placeholder".to_vec())
        .with_tool("held-call", "read", "provider")
        .held();
    let mut resolution = wire::Resolution::new();
    resolution.reply("$$tc(7)", &BTreeMap::from([(7, target)]), &mut || {
        "held-ref".into()
    });
    let descriptor =
        wire::Descriptor::new("held-set", "held-message", "rich-ui/1", &resolution.records);
    let key = owner().session_ref().unwrap();
    f.runner
        .store
        .write(&key, |tx| tx.put_output_ref_set(&descriptor, &resolution))
        .unwrap();
    let mut late = resolution.clone();
    late.records[0].state = "resolved".into();
    late.snapshots.clear();
    let late_descriptor =
        wire::Descriptor::new("held-set", "held-message", "rich-ui/1", &late.records);
    f.runner
        .store
        .write(&key, |tx| tx.put_output_ref_set(&late_descriptor, &late))
        .unwrap();
    let record = f
        .runner
        .store
        .snapshot(&key, |tx| tx.output_ref_record("held-ref"))
        .unwrap()
        .unwrap();
    assert_eq!(record.state, "held");
    assert_eq!(record.call_key.as_deref(), Some("held-call"));
    assert_eq!(
        f.runner
            .output_refs(
                &owner(),
                "session.output_ref_read",
                &json!({"ref_id":"held-ref","offset":0,"length":100})
            )
            .unwrap()["data"],
        "aGVsZCBwbGFjZWhvbGRlcg=="
    );
}

#[tokio::test]
async fn foreign_reference_is_unknown_before_content_lookup() {
    let (f, _) = setup().await;
    let mut resolution = wire::Resolution::new();
    resolution.reply(
        "$$tc(1)",
        &BTreeMap::from([(
            1,
            wire::Target::text("0", b"secret".to_vec()).with_tool("call", "read", "provider"),
        )]),
        &mut || "foreign-ref".into(),
    );
    let descriptor = wire::Descriptor::new(
        "foreign-set",
        "foreign-mid",
        "rich-ui/1",
        &resolution.records,
    );
    f.runner
        .store
        .write("another-session", |tx| {
            tx.put_output_ref_set(&descriptor, &resolution)
        })
        .unwrap();
    // Any attempted content lookup now fails, making the admission ordering observable.
    f.store
        .with_conn_fenced(|tx| tx.execute_batch("DROP TABLE harness_runner_output_ref_content"))
        .unwrap();
    for (method, params) in [
        ("session.output_refs", json!({"set_id":"foreign-set"})),
        (
            "session.output_ref_read",
            json!({"ref_id":"foreign-ref","offset":0,"length":0}),
        ),
    ] {
        assert_eq!(
            f.runner
                .output_refs(&owner(), method, &params)
                .unwrap_err()
                .code,
            "unknown_ref"
        );
    }
}

#[tokio::test]
async fn published_output_ref_records_and_descriptor_are_served_unchanged() {
    let (f, _) = setup().await;
    let vector: Value =
        serde_json::from_str(cortexkit_role_llm_runner::vectors::file("output-refs.json").unwrap())
            .unwrap();
    let mut resolution = wire::Resolution::new();
    resolution.records = serde_json::from_value(vector["records"].clone()).unwrap();
    resolution.snapshots.insert(
        resolution.records[0].sha256.clone().unwrap(),
        b"output".to_vec(),
    );
    let descriptor: wire::Descriptor =
        serde_json::from_value(vector["descriptor"].clone()).unwrap();
    f.runner
        .store
        .write(&owner().session_ref().unwrap(), |tx| {
            tx.put_output_ref_set(&descriptor, &resolution)
        })
        .unwrap();
    assert_eq!(
        f.runner
            .output_refs(&owner(), "session.output_refs", &json!({"set_id":"set-1"}))
            .unwrap()["records"],
        vector["records"]
    );
    assert_eq!(
        f.runner
            .output_refs(&owner(), "session.output_ref_read", &vector["read"])
            .unwrap(),
        vector["read_reply"]
    );
    let mut row = cortexkit_role_llm_runner::display::DisplayRow::new("assistant", vec![]);
    f.runner
        .store
        .snapshot(&owner().session_ref().unwrap(), |tx| {
            super::super::output_refs::display(tx, "mid-1", &mut row)
        })
        .unwrap();
    assert_eq!(json!(row)["output_refs"], vector["descriptor"]);
}

fn key() -> String {
    owner().session_ref().unwrap()
}

/// A runner on `f`'s store whose OpenCode 2 sessions run on `f`'s fake host, with the
/// compaction state production attaches to every runner.
fn opencode2_runner(f: &Fixture) -> Arc<Runner> {
    let tick = f.clock.clone();
    let runner = Runner::with_hosts_and_clock(
        f.store.clone(),
        crate::high_water::test_handle(&f.store),
        f.ledger.clone(),
        BTreeMap::from([(
            crate::opencode2::HARNESS.to_owned(),
            f.host.clone() as Arc<dyn host::Host>,
        )]),
        Some(Arc::new(ProviderHandle(f.provider.clone()))),
        Arc::new(move || tick.load(Ordering::SeqCst)),
    )
    .unwrap();
    crate::runner::test_providers::attach_to_runner(
        &runner,
        &f.store,
        &Arc::new(crate::runner::test_providers::Mc::default()),
    );
    runner
}

/// The fixture's session, rehomed on OpenCode 2 under a runner that hosts it.
async fn opencode2_setup() -> (Fixture, Arc<Runner>, SessionRecord) {
    let (f, mut session) = setup().await;
    let runner = opencode2_runner(&f);
    session.harness = crate::opencode2::HARNESS.to_owned();
    runner
        .store
        .write(&key(), |tx| tx.put_session(&session, 1_000_000))
        .unwrap();
    (f, runner, session)
}

/// A finished OpenCode 2 reply saying `text`. The fake host finds a message by
/// `info.id`; the other members are OpenCode 2's own.
fn reply(mid: &str, created: u64, text: &str) -> Value {
    json!({"info": {"id": mid}, "id": mid, "type": "assistant",
        "time": {"created": created, "completed": created + 1},
        "content": [{"type": "text", "text": text}]})
}

/// Give the session's host `rows`, so it serves them when the runner reads them back.
fn hold(f: &Fixture, session: &SessionRecord, rows: &[&Value]) {
    let host = session.host.as_ref().unwrap();
    f.host
        .sessions
        .lock()
        .unwrap()
        .get_mut(&host.id.0)
        .unwrap()
        .rows
        .extend(rows.iter().map(|row| row.to_string()));
}

/// Store `replies` as the OpenCode 2 driver's batch does, which notes in the same
/// transaction that each owes its references.
fn store_replies(runner: &Runner, session: &SessionRecord, replies: &[&Value]) {
    runner
        .store
        .write(&key(), |tx| {
            for reply in replies {
                super::super::output_refs::record(tx, session, reply)?;
            }
            Ok(())
        })
        .unwrap();
}

fn descriptors(runner: &Runner, mid: &str) -> Vec<wire::Descriptor> {
    runner
        .store
        .snapshot(&key(), |tx| tx.output_ref_descriptors(mid))
        .unwrap()
}

fn owes(runner: &Runner) -> bool {
    runner
        .store
        .snapshot(&key(), |tx| tx.owes_output_refs())
        .unwrap()
}

/// The first set of `mid`, once something has written it: with no new message, only a
/// retry the runner runs by itself can.
async fn wait_for_set(runner: &Runner, mid: &str) -> wire::Descriptor {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    loop {
        if let Some(set) = descriptors(runner, mid).into_iter().next() {
            return set;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the references of {mid} were never recorded"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

/// A reply's references that fail to resolve when the reply comes in stay owed. The
/// runner tries them again by itself, with no new message, and resolves them against the
/// request that wrote the reply even once later requests have pushed that one out of the
/// few a session keeps.
#[tokio::test]
async fn references_a_failure_left_are_resolved_later_against_their_own_request() {
    use base64::Engine;
    let (f, runner, mut session) = opencode2_setup().await;
    let key = key();
    let source = json!({"info": {"id": "msg_source"}, "id": "msg_source", "type": "assistant",
        "time": {"created": 900, "completed": 950},
        "content": [{"type": "tool", "id": "call_1", "name": "read", "state": {
            "status": "completed", "content": [{"type": "text", "text": "REFERENCED"}]}}]});
    let reply = reply("msg_reply", 1500, "See $$tc(7).");
    hold(&f, &session, &[&source, &reply]);
    // The request that wrote the reply showed the model number 7, the source's output.
    let compaction = runner.compaction().unwrap();
    compaction
        .sessions
        .rendered(
            &key,
            1000,
            Some(crate::neutral::views::Shown::new(vec![7], u64::MAX)),
            None,
        )
        .await
        .unwrap();
    crate::neutral::store::CompactionStore::open(f.store.clone())
        .unwrap()
        .record_numbers(&key, 1000, &[(7, "msg_source".into(), "0".into())])
        .unwrap();
    // The host isn't running when the reply comes in, so the output it names can't be
    // read: the reply is stored, its references are not.
    let host = session.host.take();
    runner
        .store
        .write(&key, |tx| tx.put_session(&session, 1_000_000))
        .unwrap();
    store_replies(&runner, &session, &[&reply]);
    runner
        .record_opencode2_output_refs(&key, std::slice::from_ref(&reply))
        .await;
    assert!(descriptors(&runner, "msg_reply").is_empty());
    assert!(owes(&runner));
    for at in 0..20 {
        compaction
            .sessions
            .rendered(&key, 2000 + at, None, None)
            .await
            .unwrap();
    }
    assert_eq!(
        compaction
            .sessions
            .writing_request(&key, 1500)
            .await
            .unwrap(),
        None,
        "the writing request is still among those kept"
    );
    // The host runs again; nothing new comes in.
    session.host = host;
    runner
        .store
        .write(&key, |tx| tx.put_session(&session, 1_000_000))
        .unwrap();
    let set = wait_for_set(&runner, "msg_reply").await;
    let records = runner
        .store
        .snapshot(&key, |tx| tx.output_ref_records(&set.set_id))
        .unwrap()
        .unwrap();
    assert_eq!(records[0].state, "resolved");
    assert_eq!(records[0].call_key.as_deref(), Some("msg_source/call_1"));
    let read = runner
        .output_refs(
            &owner(),
            "session.output_ref_read",
            &json!({"ref_id": records[0].ref_id, "offset": 0, "length": 100}),
        )
        .unwrap();
    assert_eq!(
        read["data"],
        base64::engine::general_purpose::STANDARD.encode("REFERENCED")
    );
    assert!(!owes(&runner), "the finished work is still owed");
}

/// Work a reply still owed when its process stopped is taken up by the next process at
/// its first pass of any session, with no new message for the reply's own.
#[tokio::test]
async fn references_owed_when_a_process_stopped_are_resolved_by_the_next() {
    let (f, runner, session) = opencode2_setup().await;
    let reply = reply("msg_left", 1500, "Nothing named here.");
    hold(&f, &session, &[&reply]);
    // Stored, and the process stopped before resolving its references.
    store_replies(&runner, &session, &[&reply]);
    drop(runner);
    let next = opencode2_runner(&f);
    next.record_opencode2_output_refs("another-session", &[])
        .await;
    wait_for_set(&next, "msg_left").await;
    assert!(!owes(&next));
}

/// The same work is taken up at the next process's start, before any host reports
/// anything: a session can stay idle for hours.
#[tokio::test]
async fn references_owed_when_a_process_stopped_are_resolved_at_the_next_start() {
    let (f, runner, session) = opencode2_setup().await;
    let reply = reply("msg_left", 1500, "Nothing named here.");
    hold(&f, &session, &[&reply]);
    store_replies(&runner, &session, &[&reply]);
    drop(runner);
    let next = opencode2_runner(&f);
    next.background_recovery().await;
    wait_for_set(&next, "msg_left").await;
    assert!(!owes(&next));
}

/// One ingest's replies get their reference sets in one write transaction, however
/// many replies it brings.
#[tokio::test]
async fn an_ingests_reference_sets_are_written_in_one_transaction() {
    let (_f, runner, session) = opencode2_setup().await;
    let replies: Vec<Value> = (0..3)
        .map(|n| reply(&format!("msg_{n}"), 1500 + n, "Nothing named here."))
        .collect();
    store_replies(&runner, &session, &replies.iter().collect::<Vec<_>>());
    let before = runner.store.write_transactions();
    runner.record_opencode2_output_refs(&key(), &replies).await;
    assert_eq!(runner.store.write_transactions() - before, 1);
    for n in 0..3 {
        assert_eq!(descriptors(&runner, &format!("msg_{n}")).len(), 1);
    }
    assert!(!owes(&runner));
}

/// A reference read finds its record through the index on reference ids, never by
/// scanning the session's sets, so its cost doesn't grow with them.
#[tokio::test]
async fn a_reference_is_found_through_its_index() {
    let f = fixture();
    let plan: Vec<String> = f
        .store
        .with_conn(|c| {
            let mut query = c.prepare(&format!(
                "EXPLAIN QUERY PLAN {}",
                store::output_refs::RECORD_BY_REF
            ))?;
            let plan = query
                .query_map(["session", "ref"], |row| row.get::<_, String>(3))?
                .collect();
            plan
        })
        .unwrap();
    assert!(
        plan.iter().any(|step| step.starts_with("SEARCH")
            && step.ends_with("USING PRIMARY KEY (session_ref=? AND ref_id=?)")),
        "{plan:?}"
    );
    assert!(!plan.iter().any(|step| step.contains("SCAN")), "{plan:?}");
}

/// Sets stored before the index existed are in it once it is added, and it follows every
/// set stored or removed after, whatever writes it.
#[test]
fn the_index_holds_sets_from_before_it_and_after() {
    let dir = tempfile::tempdir().unwrap();
    let (db, _ledger) = crate::tests::open(&dir.path().join("store.db"));
    let set = |ref_id: &str, set_id: &str, mid: &str| {
        let mut resolution = wire::Resolution::new();
        resolution.reply("$$tc(1)", &BTreeMap::new(), &mut || ref_id.into());
        let descriptor = wire::Descriptor::new(set_id, mid, "rich-ui/1", &resolution.records);
        (descriptor, resolution)
    };
    // A set as a build without the index stores it.
    db.migrate(
        store::output_refs::NAMESPACE,
        store::output_refs::MIGRATIONS,
    )
    .unwrap();
    let (old, old_resolution) = set("old-ref", "old-set", "old-mid");
    db.with_conn(|c| {
        c.execute(
            "INSERT INTO harness_runner_output_ref_set VALUES ('s',?1,?2,'','{}',?3)",
            [
                old.set_id.clone(),
                old.mid.clone(),
                serde_json::to_string(&old_resolution.records).unwrap(),
            ],
        )
    })
    .unwrap();
    store::output_refs::enable(&db).unwrap();
    let found = |ref_id: &str| {
        db.with_conn_fenced(|tx| store::Tx::detached(tx, "s").output_ref_record(ref_id))
            .unwrap()
            .map(|record| record.ref_id)
    };
    assert_eq!(found("old-ref").as_deref(), Some("old-ref"));
    let (new, new_resolution) = set("new-ref", "new-set", "new-mid");
    db.with_conn_fenced(|tx| {
        store::Tx::detached(tx, "s").put_output_ref_set(&new, &new_resolution)
    })
    .unwrap();
    assert_eq!(found("new-ref").as_deref(), Some("new-ref"));
    // Another session's reference is not this session's.
    let (other, other_resolution) = set("t-ref", "t-set", "t-mid");
    db.with_conn_fenced(|tx| {
        store::Tx::detached(tx, "t").put_output_ref_set(&other, &other_resolution)
    })
    .unwrap();
    assert_eq!(found("t-ref"), None);
    // A rewind removes the message's sets, and their references with them.
    db.with_conn_fenced(|tx| store::Tx::detached(tx, "s").remove_output_refs("old-mid"))
        .unwrap();
    assert_eq!(found("old-ref"), None);
    assert_eq!(found("new-ref").as_deref(), Some("new-ref"));
}

/// A reference read returns the bytes asked for, cut where the snapshot ends.
#[tokio::test]
async fn a_reference_read_returns_its_range() {
    use base64::Engine;
    let (f, _) = setup().await;
    let target =
        wire::Target::text("0", b"0123456789".to_vec()).with_tool("call", "read", "provider");
    let mut resolution = wire::Resolution::new();
    resolution.reply("$$tc(1)", &BTreeMap::from([(1, target)]), &mut || {
        "range-ref".into()
    });
    let descriptor =
        wire::Descriptor::new("range-set", "range-mid", "rich-ui/1", &resolution.records);
    f.runner
        .store
        .write(&key(), |tx| tx.put_output_ref_set(&descriptor, &resolution))
        .unwrap();
    for (offset, length, expected) in [(0, 10, "0123456789"), (3, 4, "3456"), (8, 100, "89")] {
        let read = f
            .runner
            .output_refs(
                &owner(),
                "session.output_ref_read",
                &json!({"ref_id": "range-ref", "offset": offset, "length": length}),
            )
            .unwrap();
        assert_eq!(
            read["data"],
            base64::engine::general_purpose::STANDARD.encode(expected),
            "{offset}+{length}: {read}"
        );
    }
}
