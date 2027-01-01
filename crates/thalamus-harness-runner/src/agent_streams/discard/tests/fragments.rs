use super::*;
use crate::agent_streams::door::{
    FragmentCapability, SpawnIdentity, FRAGMENT_BIND, FRAGMENT_DELETE,
};

fn driver(rig: &Rig, head: Head) -> producer::Driver {
    driver_of(rig, vec![head])
}

fn driver_of(rig: &Rig, heads: Vec<Head>) -> producer::Driver {
    producer::Driver::new(producer::Parts {
        store: rig.runner.store.clone(),
        door: rig.door.clone(),
        heads: Arc::new(Heads(heads)),
        hosts: Arc::new(Hosts),
        pacing: Pacing::default(),
        restored: false,
        naming: ContainerNaming::SessionRef,
        stops: Arc::new(|_| {}),
    })
    .unwrap()
}

fn advertise(rig: &Rig, incarnation: &str, spawn: u64) {
    rig.door
        .fragments
        .send_replace(FragmentCapability::Provided(SpawnIdentity {
            incarnation: incarnation.into(),
            spawn,
        }));
}

fn actions(rig: &Rig) -> Vec<(String, Value)> {
    rig.door.fragment_actions.lock().unwrap().clone()
}

fn methods(rig: &Rig) -> Vec<String> {
    actions(rig).into_iter().map(|(method, _)| method).collect()
}

fn debts(rig: &Rig) -> Vec<(String, String, bool)> {
    rig.runner.store.with_read(|conn| {
        conn.prepare("SELECT container,lifetime,eligible FROM harness_runner_fragment_delete ORDER BY container")?
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?
            .collect()
    }).unwrap()
}

fn bind_request(rig: &Rig, first: u64) -> Value {
    let record = rig.runner.runner.session(&rig.session).unwrap().unwrap();
    json!({
        "sessionRef": rig.session,
        "lifetime": record.incarnation(),
        "header": {"v": 1, "harness": record.harness, "session": rig.session},
        "alive_since_ms": first,
    })
}

#[tokio::test(start_paused = true)]
async fn fragments_bind_once_per_engram_spawn_and_incarnation() {
    let rig = Rig::new(true, [], false).await;
    rig.runner.store.with_conn_fenced(|tx| {
        tx.execute("DELETE FROM harness_runner_message_index WHERE session_ref=?1", [&rig.session])?;
        // The second message has an earlier timestamp: message order, not a min of times.
        tx.execute("INSERT INTO harness_runner_message_index VALUES (?1,'first',1,456),(?1,'second',2,123)", [&rig.session])?;
        Ok(())
    }).unwrap();
    let mut driver = driver(&rig, rig.head());
    advertise(&rig, "engram-test-a", 1);
    driver.settle().await;
    driver.finish_fragment_bind().await;
    assert_eq!(
        actions(&rig)
            .into_iter()
            .find(|(method, _)| method == FRAGMENT_BIND)
            .unwrap(),
        (FRAGMENT_BIND.into(), bind_request(&rig, 456))
    );
    assert_eq!(methods(&rig)[0], "session.admit");
    driver.settle().await;
    assert_eq!(
        methods(&rig)
            .iter()
            .filter(|method| *method == FRAGMENT_BIND)
            .count(),
        1
    );
    advertise(&rig, "engram-test-a", 2);
    driver.settle().await;
    driver.finish_fragment_bind().await;
    advertise(&rig, "engram-test-b", 2);
    driver.settle().await;
    driver.finish_fragment_bind().await;
    let binds: Vec<_> = actions(&rig)
        .into_iter()
        .filter(|(method, _)| method == FRAGMENT_BIND)
        .collect();
    assert_eq!(
        binds,
        vec![(FRAGMENT_BIND.into(), bind_request(&rig, 456)); 3]
    );
}

#[tokio::test(start_paused = true)]
async fn fragments_bind_is_not_called_without_engram_capability() {
    let rig = Rig::new(true, [], false).await;
    driver(&rig, rig.head()).settle().await;
    assert_eq!(
        methods(&rig).first().map(String::as_str),
        Some("session.admit")
    );
    assert!(!methods(&rig).iter().any(|method| method == FRAGMENT_BIND));
}

#[tokio::test(start_paused = true)]
async fn fragments_bind_that_never_replies_does_not_change_live_backup() {
    const OTHER: &str = "00112233445566778899aabbccddeeff";
    async fn run(hang: bool) -> (Vec<(String, Value)>, Vec<u8>, Vec<u8>) {
        let rig = Rig::new(true, [], false).await;
        let mut record = rig.runner.runner.session(&rig.session).unwrap().unwrap();
        record.launch.session_ref = OTHER.into();
        rig.runner
            .runner
            .store
            .write(OTHER, |tx| tx.put_session(&record, 1))
            .unwrap();
        let first = rig.head();
        let path = rig.runner._dir.path().join("other.jsonl");
        std::fs::write(&path, FIRST_CHAT).unwrap();
        let other = Head {
            session_ref: OTHER.into(),
            native: "native-s2".into(),
            source: Source::File { path: path.clone() },
            ..first.clone()
        };
        let mut driver = driver_of(&rig, vec![first, other]);
        driver.set_header_time(123);
        *rig.door.normal_calls.lock().unwrap() = Some(Vec::new());
        if hang {
            *rig.door.finish_bind.lock().unwrap() = Some(Arc::new(Notify::new()));
            advertise(&rig, "engram-test", 1);
        }
        let backup = async {
            driver.settle().await;
            if hang {
                while !methods(&rig).iter().any(|method| method == FRAGMENT_BIND) {
                    rig.door.fragment_activity.notified().await;
                }
            }
            let later = b"{\"another\":\"message\"}\n";
            std::fs::OpenOptions::new()
                .append(true)
                .open(path)
                .unwrap()
                .write_all(later)
                .unwrap();
            crate::agent_streams::note(
                &rig.runner.store,
                OTHER,
                crate::agent_streams::Change::Finished,
            );
            driver.settle().await;
            let first = rig.door.door.stream(&rig.session).1;
            let second = rig.door.door.stream(OTHER).1;
            assert!(first.ends_with(FIRST_CHAT));
            assert!(second.ends_with(later));
            assert_eq!(
                methods(&rig).iter().filter(|m| *m == FRAGMENT_BIND).count(),
                usize::from(hang)
            );
            let calls = rig.door.normal_calls.lock().unwrap().take().unwrap();
            (calls, first, second)
        };
        use std::io::Write;
        tokio::time::timeout(Duration::from_secs(1), backup)
            .await
            .expect("a fragment bind must not hold up stream writes")
    }
    assert_eq!(run(false).await, run(true).await);
}

#[tokio::test(start_paused = true)]
async fn fragments_bind_does_not_apply_an_answer_to_a_replacement_chat() {
    let rig = Rig::new(true, [], false).await;
    let mut driver = driver(&rig, rig.head());
    let finish = Arc::new(Notify::new());
    *rig.door.finish_bind.lock().unwrap() = Some(finish.clone());
    advertise(&rig, "engram-test", 1);
    driver.settle().await;
    tokio::time::timeout(Duration::from_secs(1), async {
        while !methods(&rig).iter().any(|method| method == FRAGMENT_BIND) {
            rig.door.fragment_activity.notified().await;
        }
    })
    .await
    .expect("Engram never received the bind");
    let mut record = rig.runner.runner.session(&rig.session).unwrap().unwrap();
    let prior = record.incarnation();
    record.incarnation = "replacement-lifetime".into();
    rig.runner
        .runner
        .store
        .write(&rig.session, |tx| tx.put_session(&record, 1))
        .unwrap();
    finish.notify_one();
    driver.finish_fragment_bind().await;
    driver.settle().await;
    driver.finish_fragment_bind().await;
    let binds: Vec<_> = actions(&rig)
        .into_iter()
        .filter(|(method, _)| method == FRAGMENT_BIND)
        .map(|(_, params)| params["lifetime"].clone())
        .collect();
    assert_eq!(binds, [json!(prior), json!(record.incarnation)]);
}

#[tokio::test(start_paused = true)]
async fn fragments_bind_uses_wall_time_without_a_message() {
    let rig = Rig::new(true, [], false).await;
    rig.runner
        .store
        .with_conn_fenced(|tx| {
            tx.execute(
                "DELETE FROM harness_runner_message_index WHERE session_ref=?1",
                [&rig.session],
            )?;
            Ok(())
        })
        .unwrap();
    advertise(&rig, "engram-test-a", 1);
    let earliest = thalamus_harness_support::now().0;
    let mut driver = driver(&rig, rig.head());
    driver.settle().await;
    driver.finish_fragment_bind().await;
    let bind = actions(&rig)
        .into_iter()
        .find(|(method, _)| method == FRAGMENT_BIND)
        .unwrap();
    let sent = bind.1["alive_since_ms"].as_u64().unwrap();
    assert!((earliest..=thalamus_harness_support::now().0).contains(&sent));
    assert_eq!(bind, (FRAGMENT_BIND.into(), bind_request(&rig, sent)));
}

#[tokio::test(start_paused = true)]
async fn fragments_bind_failure_backs_off_without_stopping_admit() {
    use std::io::Write;

    let rig = Rig::new(true, [], false).await;
    let head = rig.head();
    let Source::File { path } = head.source.clone() else {
        unreachable!()
    };
    let mut driver = driver(&rig, head);
    advertise(&rig, "engram-test-a", 1);
    rig.door
        .bind_replies
        .lock()
        .unwrap()
        .push_back(Ok(json!({"accepted":false})));
    driver.settle().await;
    driver.finish_fragment_bind().await;
    assert_eq!(methods(&rig)[..2], ["session.admit", FRAGMENT_BIND]);
    assert!(rig.door.door.stream(&rig.session).1.ends_with(FIRST_CHAT));
    assert!(driver.stopped(&rig.session).is_none());
    let later = b"{\"another\":\"message\"}\n";
    std::fs::OpenOptions::new()
        .append(true)
        .open(path)
        .unwrap()
        .write_all(later)
        .unwrap();
    crate::agent_streams::note(
        &rig.runner.store,
        &rig.session,
        crate::agent_streams::Change::Finished,
    );
    driver.settle().await;
    assert!(rig.door.door.stream(&rig.session).1.ends_with(later));
    assert_eq!(
        methods(&rig).iter().filter(|m| *m == FRAGMENT_BIND).count(),
        1
    );
    tokio::time::advance(Duration::from_secs(5)).await;
    driver.settle().await;
    driver.finish_fragment_bind().await;
    let methods = methods(&rig);
    assert_eq!(
        methods
            .iter()
            .filter(|method| *method == FRAGMENT_BIND)
            .count(),
        2
    );
    assert_eq!(methods.last().unwrap(), FRAGMENT_BIND);
}

#[tokio::test(start_paused = true)]
async fn fragments_delete_survives_erasure_and_restart_between_delete_and_discard() {
    let mut rig = Rig::asking(false, true, [], false).await;
    let lifetime = rig
        .runner
        .runner
        .session(&rig.session)
        .unwrap()
        .unwrap()
        .incarnation();
    let producer = rig.producer(ContainerNaming::SessionRef, None);
    rig.release().await;
    assert_eq!(debts(&rig), [(rig.container(), lifetime.clone(), false)]);
    let worker = rig.worker(&producer);
    let mut pending = Pending::next(&rig.runner.store).unwrap().unwrap();
    assert!(worker.is_ours(&mut pending).await.unwrap());
    advertise(&rig, "engram-test-a", 1);
    assert_eq!(
        worker
            .before_discard(&rig.session, &rig.container())
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        actions(&rig),
        [(
            FRAGMENT_DELETE.into(),
            json!({"sessionRef": rig.container(), "lifetime": lifetime})
        )]
    );
    assert!(debts(&rig).is_empty());
    // Nothing from the discard has been saved yet. A separate reader sees the deletion
    // committed, and the restarted worker finishes without resending the accepted debt.
    drop((worker, producer));
    let disk = rusqlite::Connection::open_with_flags(
        rig.runner._dir.path().join("store.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let counts = disk
        .query_row(
            "SELECT (SELECT count(*) FROM harness_runner_fragment_delete),
                (SELECT count(*) FROM harness_runner_stream_discard)",
            [],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
        )
        .unwrap();
    assert_eq!(counts, (0, 1));
    drop(disk);
    rig.runner.restart();
    let producer = rig.producer(ContainerNaming::SessionRef, None);
    let worker = rig.worker(&producer);
    assert_eq!(worker.one().await.unwrap(), Some(0));
    assert_eq!(methods(&rig), [FRAGMENT_DELETE, "session.discard"]);
    assert!(debts(&rig).is_empty());
}

#[tokio::test(start_paused = true)]
async fn fragments_delete_does_not_hold_the_part_move_barrier() {
    let rig = Rig::asking(false, true, [], false).await;
    let producer = rig.producer(ContainerNaming::SessionRef, None);
    let worker = rig.worker(&producer);
    rig.release().await;
    advertise(&rig, "engram-test-a", 1);
    let finish = Arc::new(Notify::new());
    *rig.door.finish_delete.lock().unwrap() = Some(finish.clone());
    let deleting = worker.one();
    tokio::pin!(deleting);
    tokio::select! {
        _ = rig.door.fragment_activity.notified() => {},
        result = &mut deleting => panic!("discard ended before the deletion answered: {result:?}"),
    }
    assert_eq!(methods(&rig), [FRAGMENT_DELETE]);
    let barrier = rig
        .runner
        .runner
        .part_discards
        .try_lock()
        .expect("a fragment deletion must not block a sealed-part move");
    finish.notify_one();
    drop(barrier);
    deleting.await.unwrap();
    assert_eq!(methods(&rig), [FRAGMENT_DELETE, "session.discard"]);
}

/// Engram can start to take part deletions while a discard waits for a move of sealed parts.
#[tokio::test(start_paused = true)]
async fn fragments_delete_precedes_a_discard_that_waited_for_a_part_move() {
    let rig = Rig::asking(false, true, [], false).await;
    let producer = rig.producer(ContainerNaming::SessionRef, None);
    let worker = rig.worker(&producer);
    rig.release().await;
    let moving = rig.runner.runner.part_discards.lock().await;
    let waiting = worker.one();
    tokio::pin!(waiting);
    for _ in 0..10 {
        tokio::select! {
            biased;
            result = &mut waiting => panic!("the discard didn't wait for the move: {result:?}"),
            () = tokio::task::yield_now() => {},
        }
    }
    advertise(&rig, "engram-test-a", 1);
    drop(moving);
    waiting.await.unwrap();
    assert!(methods(&rig).is_empty());
    worker.one().await.unwrap();
    assert_eq!(methods(&rig), [FRAGMENT_DELETE, "session.discard"]);
}

#[tokio::test(start_paused = true)]
async fn fragments_delete_is_owed_for_both_names_and_precedes_each_discard() {
    let rig = Rig::asking(false, true, [], false).await;
    let lifetime = rig
        .runner
        .runner
        .session(&rig.session)
        .unwrap()
        .unwrap()
        .incarnation();
    let legacy = super::legacy::copies(&rig, true).await;
    rig.door.fragment_actions.lock().unwrap().clear();
    let producer = rig.producer(ContainerNaming::SessionRef, None);
    let worker = rig.worker(&producer);
    rig.release().await;
    let mut due = [
        (rig.container(), lifetime.clone(), false),
        (legacy.clone(), lifetime.clone(), false),
    ];
    due.sort();
    assert_eq!(debts(&rig), due);
    // The pending rows, not a retained session record, supply the request's lifetime.
    rig.runner
        .store
        .with_conn_fenced(|tx| {
            tx.execute(
                "DELETE FROM harness_runner_session WHERE session_ref=?1",
                [&rig.session],
            )?;
            Ok(())
        })
        .unwrap();
    advertise(&rig, "engram-test-a", 1);
    assert_eq!(worker.one().await.unwrap(), Some(0));
    assert_eq!(worker.one().await.unwrap(), Some(0));
    assert_eq!(
        actions(&rig),
        [
            (
                FRAGMENT_DELETE.into(),
                json!({"sessionRef":rig.container(), "lifetime":lifetime})
            ),
            (
                "session.discard".into(),
                json!({"sessionRef":rig.container()})
            ),
            (
                FRAGMENT_DELETE.into(),
                json!({"sessionRef":legacy, "lifetime":lifetime})
            ),
            ("session.discard".into(), json!({"sessionRef":legacy})),
        ]
    );
    assert!(debts(&rig).is_empty());
    assert_eq!(worker.one().await.unwrap(), None);
}

#[tokio::test(start_paused = true)]
async fn fragments_delete_needs_two_agent_confirmations_and_none_for_a_merge() {
    let rig = Rig::new(
        true,
        [Ok(Resolution::Deleted), Ok(Resolution::Deleted)],
        false,
    )
    .await;
    let producer = rig.producer(ContainerNaming::SessionRef, None);
    let worker = rig.worker(&producer);
    let lifetime = rig
        .runner
        .runner
        .session(&rig.session)
        .unwrap()
        .unwrap()
        .incarnation();
    advertise(&rig, "engram-test-a", 1);
    rig.release().await;
    assert_eq!(debts(&rig), [(rig.container(), lifetime.clone(), false)]);
    assert_eq!(worker.one_fragment().await.unwrap(), None);
    assert_eq!(worker.one().await.unwrap(), Some(0));
    assert!(!debts(&rig)[0].2);
    assert!(methods(&rig).is_empty());
    rig.runner.store.with_conn_fenced(|tx| {
        tx.execute("UPDATE harness_runner_session SET record=json_set(record,'$.incarnation','inc_replacement') WHERE session_ref=?1", [&rig.session])?;
        Ok(())
    }).unwrap();
    rig.advance(CONFIRM_MS);
    assert_eq!(worker.one().await.unwrap(), Some(0));
    assert_eq!(debts(&rig), [(rig.container(), lifetime.clone(), true)]);
    worker.one().await.unwrap();
    assert_eq!(methods(&rig), [FRAGMENT_DELETE, "session.discard"]);
    assert_eq!(
        actions(&rig)[0].1,
        json!({"sessionRef":rig.container(), "lifetime":lifetime})
    );

    let moved = Rig::new(true, [Ok(Resolution::Merged)], false).await;
    let producer = moved.producer(ContainerNaming::SessionRef, None);
    moved.release().await;
    moved.worker(&producer).one().await.unwrap();
    assert!(debts(&moved).is_empty());
    assert!(methods(&moved).is_empty());
}

#[tokio::test(start_paused = true)]
async fn fragments_delete_is_not_owed_for_known_elsewhere_and_dropped_if_confirmed_elsewhere() {
    let known = Rig::asking(false, true, [], false).await;
    known.runner.store.with_conn_fenced(|tx| {
        tx.execute("INSERT INTO harness_runner_bring_back(session_ref,state,used_at_ms) VALUES (?1,'elsewhere',0)", [&known.session])?;
        Ok(())
    }).unwrap();
    known.release().await;
    assert!(debts(&known).is_empty());
    assert!(owed(&known.runner.store).unwrap().is_empty());

    let discovered = Rig::asking(false, true, [], false).await;
    let producer = discovered.producer(ContainerNaming::SessionRef, None);
    let worker = discovered.worker(&producer);
    discovered.release().await;
    assert!(!debts(&discovered)[0].2);
    discovered.door.door.set_status(
        &discovered.container(),
        json!({"place":"moved_away", "inUse":false}),
    );
    advertise(&discovered, "engram-test-a", 1);
    worker.one().await.unwrap();
    assert!(debts(&discovered).is_empty());
    assert!(owed(&discovered.runner.store).unwrap().is_empty());
    assert!(methods(&discovered).is_empty());
}

#[tokio::test(start_paused = true)]
async fn fragments_delete_waits_without_capability_and_retries_final_refusal_on_new_spawn() {
    let rig = Rig::asking(false, true, [], false).await;
    let producer = rig.producer(ContainerNaming::SessionRef, None);
    let worker = rig.worker(&producer);
    rig.release().await;
    assert_eq!(worker.one().await.unwrap(), Some(0));
    assert_eq!(methods(&rig), ["session.discard"]);
    assert_eq!(worker.one_fragment().await.unwrap(), None);
    assert!(debts(&rig)[0].2);

    advertise(&rig, "engram-test-a", 1);
    rig.door
        .delete_replies
        .lock()
        .unwrap()
        .push_back(Err(DoorError::new("invalid_request", "refused")));
    assert_eq!(worker.one_fragment().await.unwrap(), Some(0));
    assert_eq!(worker.one_fragment().await.unwrap(), None);
    rig.advance(LATE_RETRY_MS);
    assert_eq!(worker.one_fragment().await.unwrap(), None);
    assert_eq!(methods(&rig), ["session.discard", FRAGMENT_DELETE]);

    advertise(&rig, "engram-test-a", 2);
    assert_eq!(worker.one_fragment().await.unwrap(), Some(0));
    assert_eq!(
        methods(&rig),
        ["session.discard", FRAGMENT_DELETE, FRAGMENT_DELETE]
    );
    assert!(debts(&rig).is_empty());
}

#[tokio::test(start_paused = true)]
async fn fragments_delete_worker_wakes_on_a_capable_start_not_a_retirement_timer() {
    async fn saw(rig: &Rig, method: &str) {
        tokio::time::timeout(Duration::from_secs(1), async {
            while !methods(rig).iter().any(|seen| seen == method) {
                rig.door.fragment_activity.notified().await;
            }
        })
        .await
        .expect("the discard worker didn't wake");
    }

    let rig = Rig::asking(false, true, [], false).await;
    let producer = rig.producer(ContainerNaming::SessionRef, None);
    let _worker = Service::start(
        rig.runner.store.clone(),
        rig.door.clone(),
        rig.resolver.clone(),
        producer.cover.clone(),
        rig.runner.runner.clone(),
    );
    rig.release().await;
    saw(&rig, "session.discard").await;
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert!(owed(&rig.runner.store).unwrap().is_empty());
    assert_eq!(methods(&rig), ["session.discard"]);
    advertise(&rig, "engram-test-a", 2);
    saw(&rig, FRAGMENT_DELETE).await;
}

#[tokio::test(start_paused = true)]
async fn fragments_delete_waits_for_catalog_and_retries_transport_before_stream_discard() {
    let rig = Rig::asking(false, true, [], false).await;
    let producer = rig.producer(ContainerNaming::SessionRef, None);
    let worker = rig.worker(&producer);
    rig.release().await;
    rig.door.fragments.send_replace(FragmentCapability::Unknown);
    assert_eq!(worker.one().await.unwrap(), Some(0));
    assert_eq!(worker.one().await.unwrap(), Some(FIRST_BACKOFF_MS));
    assert!(methods(&rig).is_empty());
    rig.advance(FIRST_BACKOFF_MS);
    advertise(&rig, "engram-test-a", 1);
    rig.door
        .delete_replies
        .lock()
        .unwrap()
        .push_back(Err(DoorError::new("unavailable", "transport closed")));
    assert_eq!(worker.one().await.unwrap(), Some(0));
    assert_eq!(worker.one().await.unwrap(), Some(2 * FIRST_BACKOFF_MS));
    assert_eq!(methods(&rig), [FRAGMENT_DELETE]);
    rig.advance(2 * FIRST_BACKOFF_MS);
    worker.one().await.unwrap();
    assert_eq!(
        methods(&rig),
        [FRAGMENT_DELETE, FRAGMENT_DELETE, "session.discard"]
    );
    assert!(debts(&rig).is_empty());
}

#[tokio::test(start_paused = true)]
async fn fragments_delete_final_refusal_leaves_the_row_but_does_not_block_discard() {
    let rig = Rig::asking(false, true, [], false).await;
    let producer = rig.producer(ContainerNaming::SessionRef, None);
    let worker = rig.worker(&producer);
    rig.release().await;
    advertise(&rig, "engram-test-a", 1);
    rig.door
        .delete_replies
        .lock()
        .unwrap()
        .push_back(Err(DoorError::new("caller_forbidden", "refused")));
    assert_eq!(worker.one().await.unwrap(), Some(0));
    assert_eq!(methods(&rig), [FRAGMENT_DELETE, "session.discard"]);
    assert_eq!(worker.one_fragment().await.unwrap(), None);
    assert!(debts(&rig)[0].2);
}

#[tokio::test(start_paused = true)]
async fn fragments_delete_rechecks_ownership_if_rollback_consumed_unconfirmed_discard() {
    for (place, ours) in [("this_computer", true), ("another_computer", false)] {
        let rig = Rig::asking(false, true, [], false).await;
        let producer = rig.producer(ContainerNaming::SessionRef, None);
        rig.release().await;
        assert!(!debts(&rig)[0].2);
        rig.runner
            .store
            .with_conn_fenced(|tx| {
                tx.execute(
                    "DELETE FROM harness_runner_stream_discard WHERE session_ref=?1",
                    [&rig.session],
                )?;
                Ok(())
            })
            .unwrap();
        rig.door
            .door
            .set_status(&rig.container(), json!({"place":place, "inUse":false}));
        advertise(&rig, "engram-test-a", 1);
        assert_eq!(rig.worker(&producer).one_fragment().await.unwrap(), Some(0));
        assert_eq!(rig.door.door.calls("session.status"), 1);
        assert_eq!(methods(&rig).len(), usize::from(ours));
        assert!(debts(&rig).is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn fragments_delete_rechecks_agent_twice_if_rollback_consumed_unconfirmed_discard() {
    let rig = Rig::new(
        true,
        [Ok(Resolution::Deleted), Ok(Resolution::Deleted)],
        false,
    )
    .await;
    let producer = rig.producer(ContainerNaming::SessionRef, None);
    let worker = rig.worker(&producer);
    rig.release().await;
    assert!(!debts(&rig)[0].2);
    rig.runner
        .store
        .with_conn_fenced(|tx| {
            tx.execute(
                "DELETE FROM harness_runner_stream_discard WHERE session_ref=?1",
                [&rig.session],
            )?;
            Ok(())
        })
        .unwrap();
    advertise(&rig, "engram-test-a", 1);
    assert_eq!(worker.one_fragment().await.unwrap(), Some(0));
    assert!(methods(&rig).is_empty());
    assert!(!debts(&rig)[0].2);
    assert_eq!(worker.one_fragment().await.unwrap(), Some(CONFIRM_MS));
    rig.advance(CONFIRM_MS);
    assert_eq!(worker.one_fragment().await.unwrap(), Some(0));
    assert_eq!(rig.calls(), [AGENT, AGENT]);
    assert_eq!(methods(&rig), [FRAGMENT_DELETE]);
    assert!(debts(&rig).is_empty());
}

#[tokio::test(start_paused = true)]
async fn fragments_delete_is_not_owed_when_the_chat_continues_in_another_harness() {
    let rig = Rig::asking(false, true, [], false).await;
    let now = rig.runner.runner.now();
    let cut = "ab".repeat(16);
    rig.runner
        .store
        .with_conn_fenced(|tx| {
            tx.execute(
                "INSERT INTO harness_runner_sealed_move(cut_id,move_id,source,left_at)
                    VALUES (?1,'move-test',?2,?3)",
                params![cut, rig.session, sql_time(now)],
            )?;
            Ok(())
        })
        .unwrap();
    let mut record = rig.runner.runner.session(&rig.session).unwrap().unwrap();
    record.released = Some(cortexkit_role_llm_runner::session_retention::Released::new(
        now, now,
    ));
    rig.runner
        .runner
        .retire_with_calls(&rig.session, &mut record, now, &[], false)
        .unwrap();
    assert!(debts(&rig).is_empty());
    assert_eq!(owed(&rig.runner.store).unwrap(), [rig.session].into());
}

#[tokio::test(start_paused = true)]
async fn fragments_delete_is_owed_after_explicit_release_of_unused_source_history() {
    let mut rig = Rig::asking(false, true, [], false).await;
    let now = rig.runner.runner.now();
    let cut = "ab".repeat(16);
    let mut record = rig.runner.runner.session(&rig.session).unwrap().unwrap();
    let lifetime = record.incarnation();
    record.released = Some(cortexkit_role_llm_runner::session_retention::Released::new(
        now, now,
    ));
    record.release_kept_history = true;
    rig.runner
        .runner
        .store
        .write(&rig.session, |tx| tx.put_session(&record, now))
        .unwrap();
    rig.runner
        .store
        .with_conn_fenced(|tx| {
            tx.execute(
                "INSERT INTO harness_runner_sealed_move(cut_id,move_id,source,left_at)
                 VALUES (?1,'move-test',?2,?3)",
                params![cut, rig.session, sql_time(now)],
            )?;
            Ok(())
        })
        .unwrap();
    rig.runner.restart();
    let mut record = rig.runner.runner.session(&rig.session).unwrap().unwrap();
    rig.runner
        .runner
        .retire_with_calls(&rig.session, &mut record, now, &[], false)
        .unwrap();
    assert_eq!(debts(&rig), [(rig.container(), lifetime.clone(), false)]);
    rig.runner.restart();
    assert_eq!(debts(&rig), [(rig.container(), lifetime, false)]);
    assert!(methods(&rig).is_empty());
}

#[tokio::test(start_paused = true)]
async fn fragments_delete_cancels_the_old_candidate_when_a_chat_returns() {
    let rig = Rig::new(true, [Ok(Resolution::Deleted)], false).await;
    let producer = rig.producer(ContainerNaming::SessionRef, None);
    let worker = rig.worker(&producer);
    rig.release().await;
    assert!(!debts(&rig)[0].2);
    rig.runner
        .store
        .with_conn_fenced(|tx| {
            crate::agent_data::cuts::free_name(tx, &rig.session)?;
            Ok(())
        })
        .unwrap();
    advertise(&rig, "engram-test-a", 1);
    assert!(debts(&rig).is_empty());
    assert_eq!(worker.one_fragment().await.unwrap(), None);
    assert!(rig.calls().is_empty());
    assert!(methods(&rig).is_empty());
}
