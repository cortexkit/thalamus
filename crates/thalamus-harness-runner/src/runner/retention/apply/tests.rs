use super::*;
use crate::runner::{
    stand_in::{fixture, owner, Fixture},
    tests::send,
    RunRecord, SessionRecord,
};
use cortexkit_role_llm_runner::session_retention::Released;
use serde_json::json;
use std::sync::atomic::Ordering;

const WEEK_MS: u64 = 7 * 86_400_000;

fn policy() -> Value {
    json!({"keep":{"days":7},"archive_after_days":0,"backup":false,"request_dumps":false})
}

fn request(sessions: Vec<SessionRef>, dry_run: bool) -> Request {
    Request {
        owner: owner().principal.unwrap(),
        policy: policy(),
        sessions,
        dry_run,
    }
}

async fn settled(rig: &Fixture) -> SessionRef {
    let owner = owner();
    let reference = owner.session_ref().unwrap();
    rig.call(&owner, "session.send", send("hello", "first"))
        .await
        .unwrap();
    rig.handover_finished(&reference).await;
    rig.host.answer(&rig.host.only(), "done");
    rig.observe(&reference).await;
    SessionRef::try_from(reference).unwrap()
}

fn record(rig: &Fixture, session: &SessionRef) -> SessionRecord {
    rig.runner
        .store
        .snapshot(session.as_str(), |tx| tx.session())
        .unwrap()
        .unwrap()
}

fn edit(rig: &Fixture, session: &SessionRef, change: impl FnOnce(&mut SessionRecord)) {
    let mut record = record(rig, session);
    change(&mut record);
    rig.runner
        .store
        .write(session.as_str(), |tx| {
            tx.put_session(&record, rig.runner.now())
        })
        .unwrap();
}

async fn skip(rig: &Fixture, session: SessionRef, reason: SkipReason) {
    let before = rig
        .runner
        .store
        .snapshot(session.as_str(), |tx| tx.session::<Value>())
        .unwrap();
    let answer = rig
        .runner
        .apply_retention(request(vec![session.clone()], false))
        .await
        .unwrap();
    assert_eq!(
        json!(answer),
        json!({"sessions":[{"session_ref":session,"outcome":"skipped","reason":reason}]})
    );
    let after = rig
        .runner
        .store
        .snapshot(session.as_str(), |tx| tx.session::<Value>())
        .unwrap();
    assert_eq!(after, before);
}

#[tokio::test(start_paused = true)]
async fn retention_apply_assigns_starter_policy_and_the_next_sweep_expires_it() {
    let rig = fixture();
    let session = settled(&rig).await;
    let before = record(&rig, &session);
    assert!(before.retention_policy.is_none());
    assert!(before.retention.is_none());
    rig.runner.sweep().await;
    rig.clock
        .store(before.last_activity + WEEK_MS + 1, Ordering::SeqCst);
    let answer = rig
        .runner
        .apply_retention(request(vec![session.clone()], false))
        .await
        .unwrap();
    assert_eq!(
        json!(answer),
        json!({"sessions":[{"session_ref":session,"outcome":"applied"}]})
    );
    let applied = record(&rig, &session);
    assert_eq!(
        json!(applied.retention_policy),
        json!({"source":"starter","policy":policy()})
    );
    assert_eq!(applied.last_activity, before.last_activity);
    assert_eq!(applied.released, None);
    assert_eq!(
        applied.expired_at, None,
        "the operation must leave expiry to the sweep"
    );
    rig.runner.sweep().await;
    assert_eq!(
        record(&rig, &session).expired_at,
        Some(before.last_activity + WEEK_MS)
    );
}

#[tokio::test]
async fn retention_apply_skips_missing_session() {
    skip(
        &fixture(),
        SessionRef::try_from("0".repeat(32)).unwrap(),
        SkipReason::NotFound,
    )
    .await;
}

#[tokio::test]
async fn retention_apply_skips_expired_session() {
    let rig = fixture();
    let session = settled(&rig).await;
    edit(&rig, &session, |record| {
        record.expired_at = Some(record.last_activity)
    });
    skip(&rig, session, SkipReason::Expired).await;
}

#[tokio::test]
async fn retention_apply_skips_session_with_an_elapsed_legacy_policy() {
    let rig = fixture();
    let session = settled(&rig).await;
    let before = record(&rig, &session);
    edit(&rig, &session, |record| record.retention = Some(1));
    rig.clock
        .store(before.last_activity + 1001, Ordering::SeqCst);
    skip(&rig, session, SkipReason::Expired).await;
}

#[tokio::test]
async fn retention_apply_skips_a_different_owner_even_its_alias() {
    let rig = fixture();
    let session = settled(&rig).await;
    edit(&rig, &session, |record| {
        record.owner.principal = Principal::Reserved {
            module_id: "prefrontal".into(),
        }
    });
    skip(&rig, session, SkipReason::OwnerMismatch).await;
}

#[tokio::test]
async fn retention_apply_skips_head() {
    let rig = fixture();
    let session = settled(&rig).await;
    edit(&rig, &session, |record| record.head = true);
    skip(&rig, session, SkipReason::Head).await;
}

#[tokio::test]
async fn retention_apply_skips_existing_policy() {
    let rig = fixture();
    let session = settled(&rig).await;
    let existing =
        json!({"keep":{"days":30},"archive_after_days":0,"backup":false,"request_dumps":false});
    edit(&rig, &session, |record| {
        record.retention_policy = Some(FrozenPolicy::starter(
            decode_policy_value(&existing).unwrap(),
        ))
    });
    skip(&rig, session, SkipReason::HasPolicy).await;
}

#[tokio::test]
async fn retention_apply_skips_released_session() {
    let rig = fixture();
    let session = settled(&rig).await;
    edit(&rig, &session, |record| {
        record.released = Some(Released::new(rig.runner.now(), rig.runner.now()))
    });
    skip(&rig, session, SkipReason::Released).await;
}

async fn skip_live_run(state: &str) {
    let rig = fixture();
    let session = settled(&rig).await;
    let lineage = record(&rig, &session).lineage;
    rig.runner
        .store
        .write(session.as_str(), |tx| {
            let (_, mut run) = tx.newest_run_summary::<RunRecord>(&lineage, None)?.unwrap();
            run.state = state.into();
            run.ended_at = None;
            tx.put_run(&run.run_id, &run)
        })
        .unwrap();
    skip(&rig, session, SkipReason::Busy).await;
}

#[tokio::test]
async fn retention_apply_skips_pending_run() {
    skip_live_run("pending").await;
}

#[tokio::test]
async fn retention_apply_skips_active_run() {
    skip_live_run("active").await;
}

#[tokio::test]
async fn retention_keeps_the_hold_for_a_stopped_reply_that_began() {
    use crate::runner::store::entries::{EntryInput, SourceCheckpoint};

    for reply_began in [true, false] {
        let rig = fixture();
        let session = settled(&rig).await;
        let mut record = record(&rig, &session);
        let now = rig.runner.now();
        let row = json!({
            "id":"stopped", "type":"assistant", "time":{"created":now,"completed":now},
            "error":{"type":"aborted"}, "model":{"providerID":"probe","id":"probe"},
            "content":if reply_began { json!([{"type":"text","text":"a partial reply"}]) } else { json!([]) }
        }).to_string();
        rig.runner
            .store
            .write(session.as_str(), |tx| {
                // Retirement won before the runner could reconcile the stopped host reply
                // with the active run. Its entry and accounting facts are already durable.
                let (_, mut run) = tx
                    .newest_run_summary::<RunRecord>(&record.lineage, None)?
                    .unwrap();
                run.state = "active".into();
                run.ended_at = None;
                run.budget_hold = Some(crate::routing::PlacedHold {
                    hold_id: "example-hold".into(),
                    admission_id: "example-admission".into(),
                    expires_at_ms: now + 10_000,
                    owner: None,
                    first_step: None,
                });
                tx.put_run(&run.run_id, &run)?;
                tx.append_entries(
                    &record.lineage,
                    &[EntryInput {
                        mid: "stopped",
                        raw: &row,
                        written_at: now,
                        role: "assistant",
                        parent_mid: None,
                        origin: "host",
                        host_semantic_digest: "semantic",
                        entry_digest: "content",
                        run_id: Some(&run.run_id),
                        delivered_as: None,
                        anchor_mid: None,
                        tag_rendered: false,
                    }],
                    SourceCheckpoint::default(),
                )?;
                assert_eq!(
                    tx.run_facts(&record.lineage, &run.run_id)?
                        .unwrap()
                        .usage
                        .stopped_steps,
                    reply_began.then_some(1)
                );
                Ok(())
            })
            .unwrap();

        rig.runner
            .retire(session.as_str(), &mut record, now)
            .unwrap();
        let release = rig
            .runner
            .store
            .next_budget_release()
            .unwrap()
            .map(|row| row.hold_id);
        assert_eq!(
            release.as_deref(),
            (!reply_began).then_some("example-hold"),
            "a stopped reply that began must never release its hold as unspent"
        );
    }
}

#[tokio::test]
async fn retention_apply_dry_run_writes_nothing_and_reports_the_same_outcomes() {
    let rig = fixture();
    let session = settled(&rig).await;
    let before = record(&rig, &session);
    let missing = SessionRef::try_from("0".repeat(32)).unwrap();
    let refs = vec![session.clone(), missing, session.clone()];
    let preview = rig
        .runner
        .apply_retention(request(refs.clone(), true))
        .await
        .unwrap();
    assert_eq!(json!(record(&rig, &session)), json!(before));
    let actual = rig
        .runner
        .apply_retention(request(refs, false))
        .await
        .unwrap();
    assert_eq!(json!(preview), json!(actual));
    assert_eq!(preview.sessions[0].outcome, Outcome::Applied);
    assert_eq!(
        preview.sessions[2].outcome,
        Outcome::Skipped {
            reason: SkipReason::HasPolicy
        }
    );
}

#[tokio::test]
async fn retention_apply_refuses_oversized_batches_and_invalid_policies_before_writing() {
    let rig = fixture();
    let session = settled(&rig).await;
    let batch = request(vec![session.clone(); MAX_SESSIONS + 1], false);
    let refused = rig.runner.apply_retention(batch).await.err().unwrap();
    assert_eq!(refused.code, "invalid_params");
    let mut invalid_policy = request(vec![session.clone()], false);
    invalid_policy.policy["keep"]["days"] = json!(366);
    let refused = rig
        .runner
        .apply_retention(invalid_policy)
        .await
        .err()
        .unwrap();
    assert_eq!(refused.code, "invalid_params");
    assert!(record(&rig, &session).retention_policy.is_none());
}
