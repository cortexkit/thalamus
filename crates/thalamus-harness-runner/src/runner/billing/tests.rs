use super::*;
use crate::runner::stand_in::{fixture, owner, Fixture};
use std::sync::atomic::Ordering;
use std::time::Instant;

async fn workload(sessions: usize) -> (Fixture, SessionRecord, usize) {
    let f = fixture();
    let owner = owner();
    f.call(
        &owner,
        "session.send",
        super::super::tests::send("hello", "first"),
    )
    .await
    .unwrap();
    let mut session = f
        .runner
        .session(&owner.session_ref().unwrap())
        .unwrap()
        .unwrap();
    // Include the plan and an inline payload in the records the real snapshot decodes.
    let mut frozen = (*session.frozen).clone();
    frozen.insert("billing_padding".into(), json!("x".repeat(12_000)));
    session.frozen = frozen.into();
    let record = serde_json::to_string(&session).unwrap();
    f.store.with_conn_fenced(|tx| {
        tx.execute("DELETE FROM harness_runner_session", [])?;
        let mut insert = tx.prepare("INSERT INTO harness_runner_session(session_ref, record, updated_at) VALUES (?1, ?2, ?3)")?;
        for i in 0..sessions {
            insert.execute(rusqlite::params![format!("s{i:04}"), record, crate::sqlite_integer::sql_i64(f.runner.now())?])?;
        }
        Ok(())
    }).unwrap();
    std::fs::create_dir_all(f._dir.path().join(SHARED_STORE)).unwrap();
    f.runner.enable_billing(f._dir.path(), None).unwrap();
    (f, session, record.len())
}

fn billing(f: &Fixture) -> Arc<Billing> {
    f.runner.billing.read().unwrap().as_ref().unwrap().clone()
}

fn change(f: &Fixture, session: &mut SessionRecord, index: usize) -> DeclaredPart {
    let before = declared_part(session);
    session.host.as_mut().unwrap().native_id.0 = format!("new{index:04}");
    put(f, session, index);
    before
}

fn put(f: &Fixture, session: &SessionRecord, index: usize) {
    f.store
        .with_conn_fenced(|tx| {
            assert_eq!(
                tx.execute(
                    "UPDATE harness_runner_session SET record=?1 WHERE session_ref=?2",
                    rusqlite::params![
                        serde_json::to_string(session).unwrap(),
                        format!("s{index:04}")
                    ],
                )?,
                1
            );
            Ok(())
        })
        .unwrap();
}

/// Pause the first publisher after its read, then commit changes in different sessions
/// while it is in flight. None of their refreshes may return before the follow-up.
async fn overlapping_changes(f: &Fixture, template: &SessionRecord, changes: usize) {
    let (read, has_read) = tokio::sync::oneshot::channel();
    let (release, resume) = std::sync::mpsc::channel();
    *billing(f).after_read.lock().unwrap() = Some(Box::new(move || {
        read.send(()).unwrap();
        let _ = resume.recv();
    }));

    let mut first_record = template.clone();
    let before = change(f, &mut first_record, 0);
    let first = f.runner.publish_billing_change(Some(before), &first_record);
    tokio::pin!(first);
    assert!(futures_util::poll!(&mut first).is_pending());
    tokio::select! {
        read = has_read => read.unwrap(),
        result = &mut first => panic!("publication finished before its snapshot hook: {result:?}"),
    }

    let changed: Vec<_> = (1..changes)
        .map(|i| {
            let mut session = template.clone();
            let before = change(f, &mut session, i);
            (before, session)
        })
        .collect();
    let mut waiting = Vec::new();
    for (before, session) in changed {
        let runner = &f.runner;
        let mut receipt =
            Box::pin(async move { runner.publish_billing_change(Some(before), &session).await });
        assert!(futures_util::poll!(&mut receipt).is_pending());
        waiting.push(receipt);
    }
    release.send(()).unwrap();
    first.await.unwrap();
    for receipt in waiting {
        receipt.await.unwrap();
    }
}

#[tokio::test]
async fn a_billing_burst_reads_and_installs_only_one_follow_up() {
    const CHANGES: usize = 10;
    let (f, template, _) = workload(CHANGES).await;
    let billing = billing(&f);
    billing.publish_reads.store(0, Ordering::SeqCst);
    billing.publish_writes.store(0, Ordering::SeqCst);

    overlapping_changes(&f, &template, CHANGES).await;
    assert_eq!(
        billing.publish_reads.load(Ordering::SeqCst),
        2,
        "snapshot reads"
    );
    assert_eq!(
        billing.publish_writes.load(Ordering::SeqCst),
        2,
        "roots installs"
    );
}

#[tokio::test]
async fn a_billing_burst_finishes_with_the_sequential_publication_bytes() {
    const CHANGES: usize = 10;
    let (f, template, _) = workload(CHANGES + 1).await;
    let done = format!("s{CHANGES:04}");
    let done_at = f.runner.now();
    assert_eq!(
        f.runner.publish_billing(Some(&done)).unwrap(),
        Some(done_at)
    );
    f.clock.fetch_add(10_000, Ordering::SeqCst);

    overlapping_changes(&f, &template, CHANGES).await;
    let path = billing(&f).directory.join("roots.json");
    let coalesced = std::fs::read(&path).unwrap();

    // Replay the same commits with the original, one-snapshot-per-change publication.
    // Use the same directory: its canonical path is part of the serialized document.
    for i in 0..CHANGES {
        put(&f, &template, i);
    }
    f.runner.publish_billing(None).unwrap();
    for i in 0..CHANGES {
        change(&f, &mut template.clone(), i);
        f.runner.publish_billing(None).unwrap();
    }
    let sequential = std::fs::read(path).unwrap();
    let document: Document = serde_json::from_slice(&sequential).unwrap();
    assert_eq!(document.done_at(&done), Some(done_at));
    assert_eq!(
        document
            .shared_sessions()
            .filter(|item| item.session.starts_with("new"))
            .count(),
        CHANGES
    );
    assert_eq!(coalesced, sequential);
}

/// When a move brings a chat here, a limit says up to which message its usage was counted
/// already. For OpenCode that limit is a sequence number, and OpenCode gives a chat's messages new ones
/// when they come back. A chat that waits for them isn't listed, or the old limit would hide
/// messages or count some twice. It is listed while its messages are taken in, and before a move
/// brings them, whose usage was counted where they come from.
#[tokio::test]
async fn a_waiting_chats_old_limit_is_listed_only_when_its_messages_come() {
    use crate::agent_data::freeze::{Returning, Stage};
    const CHAT: &str = "s0000";
    const CUT: &str = "00000000000000000000000000000041";
    for by_a_move in [false, true] {
        let (f, session, _) = workload(1).await;
        let native = session.host.as_ref().unwrap().native_id.0.clone();
        f.store
            .with_conn_fenced(|tx| {
                tx.execute(
                    "INSERT INTO runner_move_cut VALUES (?1,'[]','activated')",
                    [CUT],
                )?;
                tx.execute(
                    "INSERT INTO runner_move_receive VALUES (?1,?2,?3,?4,1)",
                    [CHAT, CUT, &native, r#"{"billing_cut":{"seq":7}}"#],
                )?;
                tx.execute(
                    "INSERT INTO harness_runner_bring_back(session_ref,state,used_at_ms)
                     VALUES (?1,'waiting',1)",
                    [CHAT],
                )
            })
            .unwrap();
        // The list is in no backup, so the new computer begins without one.
        std::fs::remove_file(billing(&f).directory.join("roots.json")).unwrap();
        f.runner.enable_billing(f._dir.path(), None).unwrap();
        let gate = &f.runner.store.cuts.gate;
        gate.wait_for_test(CHAT, Returning::Restoring);
        let limit = || {
            f.runner.publish_billing(None).unwrap();
            let billing = billing(&f);
            let published = billing.published.lock().unwrap();
            let mut listed = published.document.shared_sessions();
            listed
                .find(|item| item.session_ref == CHAT)
                .map(|item| item.imported_through_seq)
        };
        assert_eq!(limit(), None, "it waits");
        let places = gate.write_return(CHAT, Stage::Places).unwrap();
        assert_eq!(limit(), None, "it gets its places");
        drop(places);
        if by_a_move {
            assert_eq!(gate.arrive("another-cut", CHAT), Some(true));
            assert_eq!(limit(), Some(Some(7)), "a move brings it");
        } else {
            let _intake = gate.write_return(CHAT, Stage::Intake).unwrap();
            assert_eq!(limit(), Some(Some(7)), "its messages are taken in");
        }
    }
}

#[tokio::test]
#[ignore = "measurement: run alone with --ignored --nocapture on Linux"]
async fn billing_publication_workload() {
    const CHANGES: usize = 10;
    for sessions in [100, 1_000, 5_000] {
        let (f, template, bytes_per_record) = workload(sessions).await;
        let billing = billing(&f);
        let path = billing.directory.join("roots.json");
        billing.publish_reads.store(0, Ordering::SeqCst);
        billing.publish_writes.store(0, Ordering::SeqCst);
        let mut time = Duration::ZERO;
        for i in 0..CHANGES {
            let mut session = template.clone();
            let before = change(&f, &mut session, i);
            let started = Instant::now();
            f.runner
                .publish_billing_change(Some(before), &session)
                .await
                .unwrap();
            time += started.elapsed();
        }
        let bytes = std::fs::read(&path).unwrap();
        let document: Document = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(document.shared_sessions().count(), sessions);
        println!(
            "billing isolated: sessions={sessions} changes={CHANGES} snapshot_reads={} installs={} snapshot_record_bytes_approx={} document_bytes={} publish_us={}",
            billing.publish_reads.load(Ordering::SeqCst),
            billing.publish_writes.load(Ordering::SeqCst),
            sessions * bytes_per_record,
            bytes.len(),
            time.as_micros(),
        );

        for i in 0..CHANGES {
            put(&f, &template, i);
        }
        f.runner.publish_billing(None).unwrap();
        billing.publish_reads.store(0, Ordering::SeqCst);
        billing.publish_writes.store(0, Ordering::SeqCst);
        let started = Instant::now();
        overlapping_changes(&f, &template, CHANGES).await;
        let elapsed = started.elapsed();
        assert_eq!(std::fs::read(path).unwrap(), bytes);
        println!(
            "billing overlapping: sessions={sessions} changes={CHANGES} snapshot_reads={} installs={} commit_and_publish_us={}",
            billing.publish_reads.load(Ordering::SeqCst),
            billing.publish_writes.load(Ordering::SeqCst),
            elapsed.as_micros(),
        );
    }
}
