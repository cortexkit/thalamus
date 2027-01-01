use super::*;

const HEAD: &[u8] = b"head";
const HOUR: u64 = 3_600_000;
const MINUTE: u64 = 60_000;

pub(super) async fn copies(rig: &Rig, legacy_exists: bool) -> String {
    let old = ContainerNaming::Legacy.container(&rig.session);
    let door = Door::new(rig.door.clone());
    if legacy_exists {
        door.admit(&old, 0, HEAD).await.unwrap();
    }
    door.admit(&rig.session, 0, HEAD).await.unwrap();
    rig.runner
        .store
        .with_conn_fenced(|tx| {
            tx.execute(
                "INSERT INTO harness_runner_agent_stream
                    (session_ref, container, harness, native_session, host_version, stream_end,
                     hash_state, position, unconfirmed, cloud_end, covered, updated_at_ms)
                 VALUES (?1, ?2, 'pi', 'native', 'test-1', 4, '', '{}', '[]', 4, 1, 0)",
                params![rig.session, old],
            )?;
            tx.execute(
                "INSERT INTO harness_runner_move_stream
                    (session_ref, container, harness, native_session, host_version, stream_end,
                     hash_state, position, unconfirmed, cloud_end, covered, updated_at_ms)
                 SELECT session_ref, session_ref, harness, native_session, host_version, stream_end,
                        hash_state, position, unconfirmed, cloud_end, covered, updated_at_ms
                 FROM harness_runner_agent_stream WHERE session_ref=?1",
                [&rig.session],
            )?;
            Ok(())
        })
        .unwrap();
    old
}

fn first_fill(rig: &Rig, end: Option<i64>) {
    rig.runner
        .store
        .with_conn_fenced(|tx| {
            tx.execute(
                "UPDATE harness_runner_move_stream SET first_fill_end=?2 WHERE session_ref=?1",
                params![rig.session, end],
            )?;
            Ok(())
        })
        .unwrap();
}

fn checked(rig: &Rig) -> Vec<(&'static str, String)> {
    rig.door.checks_and_discards.lock().unwrap().clone()
}

#[tokio::test(start_paused = true)]
async fn legacy_cleanup_requires_first_fill_and_fresh_cloud_parity() {
    let mut rig = Rig::new(true, [], false).await;
    Arc::get_mut(&mut rig.door).unwrap().door = StandInDoor::new();
    let old = copies(&rig, true).await;
    let producer = rig.producer(ContainerNaming::SessionRef, None);
    let worker = rig.worker(&producer);

    assert_eq!(
        worker.step(ContainerNaming::SessionRef).await.unwrap(),
        Some(HOUR)
    );
    assert!(checked(&rig).is_empty());
    first_fill(&rig, Some(4));
    assert_eq!(worker.step(ContainerNaming::Legacy).await.unwrap(), None);
    assert!(checked(&rig).is_empty());

    // Both ends on the stored cursor say four; Engram has not uploaded those bytes.
    worker.step(ContainerNaming::SessionRef).await.unwrap();
    assert_eq!(checked(&rig), [("offsets", rig.session.clone())]);
    assert_eq!(rig.door.door.stream(&old).1, HEAD);
    // A restarted Engram can also report equal ends that are below the first fill.
    rig.door.door.lose_unconfirmed(&rig.session);
    rig.advance(HOUR);
    worker.step(ContainerNaming::SessionRef).await.unwrap();
    assert!(rig.discards().is_empty());

    Door::new(rig.door.clone())
        .admit(&rig.session, 0, HEAD)
        .await
        .unwrap();
    rig.door.door.upload(&rig.session, None);
    rig.advance(HOUR);
    worker.step(ContainerNaming::SessionRef).await.unwrap();
    assert_eq!(
        checked(&rig),
        [
            ("offsets", rig.session.clone()),
            ("offsets", rig.session.clone()),
            ("offsets", rig.session.clone()),
            ("discard", old.clone()),
        ]
    );
    assert_eq!(rig.door.door.stream(&old), (4, Vec::new()));
    assert_eq!(rig.door.door.stream(&rig.session).1, HEAD);
    assert!(rig.calls().is_empty());
}

#[tokio::test(start_paused = true)]
async fn legacy_cleanup_resumes_and_records_an_already_gone_container() {
    let mut rig = Rig::new(true, [], false).await;
    let old = copies(&rig, false).await;
    first_fill(&rig, Some(4));
    rig.door
        .door
        .refuse_next("session.offsets", "unavailable", Value::Null);
    let producer = rig.producer(ContainerNaming::SessionRef, None);
    let worker = rig.worker(&producer);
    worker.step(ContainerNaming::SessionRef).await.unwrap();
    assert!(rig.discards().is_empty());
    drop((worker, producer));

    rig.runner.restart();
    rig.advance(HOUR - 1);
    let producer = rig.producer(ContainerNaming::SessionRef, None);
    let worker = rig.worker(&producer);
    assert_eq!(
        worker.step(ContainerNaming::SessionRef).await.unwrap(),
        Some(1)
    );
    rig.advance(1);
    worker.step(ContainerNaming::SessionRef).await.unwrap();
    assert_eq!(rig.discards(), [old]);
    drop((worker, producer));

    rig.runner.restart();
    rig.advance(HOUR);
    let producer = rig.producer(ContainerNaming::SessionRef, None);
    assert_eq!(
        rig.worker(&producer)
            .step(ContainerNaming::SessionRef)
            .await
            .unwrap(),
        Some(HOUR)
    );
    assert_eq!(rig.discards().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn legacy_cleanup_leaves_a_head_alone_after_a_stop_refusal() {
    let rig = Rig::new(true, [], false).await;
    let old = copies(&rig, true).await;
    first_fill(&rig, Some(4));
    rig.door
        .door
        .refuse_next("session.discard", "caller_forbidden", Value::Null);
    let producer = rig.producer(ContainerNaming::SessionRef, None);
    let worker = rig.worker(&producer);
    worker.step(ContainerNaming::SessionRef).await.unwrap();
    assert_eq!(rig.discards().as_slice(), std::slice::from_ref(&old));
    assert_eq!(rig.door.door.stream(&old).1, HEAD);
    drop((worker, producer));

    rig.advance(HOUR);
    let producer = rig.producer(ContainerNaming::SessionRef, None);
    let worker = rig.worker(&producer);
    assert_eq!(
        worker.step(ContainerNaming::SessionRef).await.unwrap(),
        Some(HOUR)
    );
    assert_eq!(rig.discards(), [old]);
    assert_eq!(rig.door.door.calls("session.offsets"), 1);
}

#[tokio::test(start_paused = true)]
async fn legacy_cleanup_and_retirement_never_discard_the_old_copy_twice() {
    for cleanup_first in [true, false] {
        let rig = Rig::new(
            true,
            [Ok(Resolution::Deleted), Ok(Resolution::Deleted)],
            false,
        )
        .await;
        let old = copies(&rig, true).await;
        first_fill(&rig, Some(4));
        let producer = rig.producer(ContainerNaming::SessionRef, None);
        let worker = rig.worker(&producer);
        if cleanup_first {
            worker.step(ContainerNaming::SessionRef).await.unwrap();
            assert_eq!(rig.discards().as_slice(), std::slice::from_ref(&old));
        }

        let now = rig.runner.runner.now();
        rig.runner
            .store
            .with_conn_fenced(|tx| {
                enqueue(tx, &rig.session, AGENT, ContainerNaming::SessionRef, now)
            })
            .unwrap();
        assert_eq!(
            worker.step(ContainerNaming::SessionRef).await.unwrap(),
            Some(0)
        );
        assert_eq!(
            worker.step(ContainerNaming::SessionRef).await.unwrap(),
            Some(MINUTE)
        );
        assert_eq!(rig.discards().len(), usize::from(cleanup_first));
        rig.advance(MINUTE);
        for _ in 0..3 {
            worker.step(ContainerNaming::SessionRef).await.unwrap();
        }
        let expected = if cleanup_first {
            [old, rig.session.clone()]
        } else {
            [rig.session.clone(), old]
        };
        assert_eq!(rig.discards(), expected);
        rig.advance(HOUR);
        assert_eq!(
            worker.step(ContainerNaming::SessionRef).await.unwrap(),
            Some(HOUR)
        );
        assert_eq!(rig.discards(), expected);
    }
}

#[tokio::test(start_paused = true)]
async fn legacy_cleanup_rechecks_the_replacement_after_offsets() {
    let rig = Rig::new(true, [], false).await;
    let old = copies(&rig, true).await;
    first_fill(&rig, Some(4));
    let producer = rig.producer(ContainerNaming::SessionRef, None);
    let worker = rig.worker(&producer);

    rig.door.door.stall("session.offsets");
    let (result, ()) = tokio::join!(worker.step(ContainerNaming::SessionRef), async {
        rig.door.offsets_started.notified().await;
        rig.runner
            .store
            .with_conn_fenced(|tx| {
                tx.execute(
                    "DELETE FROM harness_runner_move_stream WHERE session_ref=?1",
                    [&rig.session],
                )?;
                Ok(())
            })
            .unwrap();
        rig.door.door.release("session.offsets");
    });
    assert_eq!(result.unwrap(), Some(MINUTE));
    assert_eq!(checked(&rig), [("offsets", rig.session.clone())]);
    assert_eq!(rig.door.door.stream(&old).1, HEAD);
    rig.advance(HOUR);
    assert_eq!(
        worker.step(ContainerNaming::SessionRef).await.unwrap(),
        Some(HOUR)
    );
    assert_eq!(checked(&rig), [("offsets", rig.session.clone())]);
}

#[tokio::test(start_paused = true)]
async fn legacy_cleanup_releases_the_move_gate_when_offsets_stalls() {
    let rig = Rig::new(true, [], false).await;
    let old = copies(&rig, true).await;
    first_fill(&rig, Some(4));
    let producer = rig.producer(ContainerNaming::SessionRef, None);
    let worker = rig.worker(&producer);
    rig.door.door.stall("session.offsets");

    let (result, ()) = tokio::join!(worker.step(ContainerNaming::SessionRef), async {
        rig.door.offsets_started.notified().await;
        assert!(tokio::time::timeout(
            Duration::from_secs(1),
            rig.runner.runner.move_receive_gates([rig.session.as_str()]),
        )
        .await
        .is_err());
    });
    assert_eq!(result.unwrap(), Some(MINUTE));
    let _gates = tokio::time::timeout(
        Duration::from_secs(1),
        rig.runner.runner.move_receive_gates([rig.session.as_str()]),
    )
    .await
    .unwrap();
    assert!(rig.discards().is_empty());
    assert_eq!(rig.door.door.stream(&old).1, HEAD);
}
