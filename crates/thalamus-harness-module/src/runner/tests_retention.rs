//! Retiring a session's lifetime, and which runners take a send's `retention`.
use super::*;
use crate::runner::stand_in::{fixture, owner};

/// Two callers that both read the session before either expired it (the sweep, and a
/// send that arrived meanwhile) retire its lifetime once. The second finds the cleanup
/// the first started, inside its own removal transaction, and leaves the session as the
/// first retired it instead of retiring it again.
#[tokio::test]
async fn a_lifetime_two_callers_both_saw_live_is_retired_once() {
    let f = fixture();
    f.call(&owner(), "session.send", send("hello there", "first"))
        .await
        .unwrap();
    f.host.answer(&f.host.only(), "general kenobi");
    f.call(&owner(), "session.read", json!({})).await.unwrap();
    let key = owner().session_ref().unwrap();
    let live = f.runner.session(&key).unwrap().unwrap();
    let mut first = live.clone();
    f.runner.retire(&key, &mut first, 1_000).unwrap();
    let retired = f.runner.session(&key).unwrap().unwrap();
    assert_eq!(retired.expired_at, Some(1_000));
    let mut second = live.clone();
    f.runner
        .retire(&key, &mut second, 2_000)
        .expect("the second retirement failed");
    let after = f.runner.session(&key).unwrap().unwrap();
    assert_eq!(
        serde_json::to_value(&after).unwrap(),
        serde_json::to_value(&retired).unwrap(),
        "the lifetime was retired a second time"
    );
}

/// A send to a Pi head carrying `retention`.
fn retained() -> Value {
    json!({"send_id": "kept", "prompt": "hello", "retention": 3600})
}

/// Asserts `answer` is the refusal llm-runner §9.1 gives a runner without the `retention`
/// group: "A runner without the group refuses any retention as `invalid_params {field:
/// \"retention\"}`, never ignores it. Refusals write nothing."
fn refused_by_name(answer: Result<Value, Refusal>) {
    let refused = answer.expect_err("Pi accepted a send carrying retention");
    assert_eq!(refused.code, errors::INVALID_PARAMS, "{refused:?}");
    assert_eq!(
        refused.detail,
        Some(json!({"field": "retention"})),
        "{refused:?}"
    );
}

/// What the runner stored for `binding`'s session: its record, sends and runs.
fn stored(runner: &Runner, binding: &Binding) -> (Option<Value>, Vec<Value>, Vec<Value>) {
    runner
        .store
        .read(&binding.session_ref().unwrap(), |tx| {
            Ok((tx.session()?, tx.sends()?, tx.runs()?))
        })
        .unwrap()
}

/// Pi's `role.describe` declares no `retention` group, so a send to an adopted Pi head
/// carrying `retention` is refused naming it before anything is done for the send: its
/// prompt never reaches the plan's `pre_user` hook (Magic Context here), and no send
/// record or run is stored. The same send without the member is then accepted under the
/// same key, passing the hook once: the head takes sends, and the refusal left no record
/// behind that the key would replay or clash with.
#[tokio::test]
async fn a_pi_head_refuses_a_sends_retention_before_anything_is_done_for_it() {
    use crate::pi_head::open::tests as pi;
    assert!(!GROUPS_PI.contains(&groups::RETENTION));
    let f = pi::fixture();
    let mc = Arc::new(crate::runner::test_providers::Mc::default());
    pi::subscribe_pre_user(&f, &mc);
    let core = pi::adopted_head(&f, "pi-retention").await;
    let runner = pi::runner(&f);
    let before = stored(&runner, &core);
    refused_by_name(pi::call_as(&runner, &core, "session.send", retained()).await);
    let hooked = mc.calls_to("transform.hook");
    assert!(
        hooked.is_empty(),
        "the refused send's prompt passed the pre_user hook: {hooked:?}"
    );
    let after = stored(&runner, &core);
    assert_eq!(after, before, "the refused send wrote");
    assert!(
        after.1.is_empty(),
        "a send record was stored: {:?}",
        after.1
    );
    assert!(after.2.is_empty(), "a run was stored: {:?}", after.2);
    pi::call_as(
        &runner,
        &core,
        "session.send",
        json!({"send_id": "kept", "prompt": "hello"}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("the send without retention was refused: {refusal:?}"));
    assert_eq!(mc.calls_to("transform.hook").len(), 1);
    drop(runner.send_gate(&core.session_ref().unwrap()).await);
    let (_, sends, runs) = stored(&runner, &core);
    assert_eq!((sends.len(), runs.len()), (1, 1), "{sends:?} {runs:?}");
}

/// A send from the scope's owner, with the folder a new session needs, that would create a
/// Pi session (no Pi has attached it) is refused naming `retention` too, and stores no
/// session, send record or run.
#[tokio::test]
async fn a_send_creating_a_pi_session_is_refused_for_its_retention() {
    use crate::pi_head::open::tests as pi;
    let f = pi::fixture();
    let runner = pi::runner(&f);
    let mut scope_owner = pi::head_binding("pi-unattached", "core");
    scope_owner.set_folder("/project");
    refused_by_name(pi::call_as(&runner, &scope_owner, "session.send", retained()).await);
    assert_eq!(stored(&runner, &scope_owner), (None, vec![], vec![]));
}

/// OpenCode 2 declares `retention`, so a send carrying it is accepted there and its
/// retention is frozen on the session it creates.
#[tokio::test]
async fn an_opencode2_session_takes_a_sends_retention() {
    assert!(GROUPS_OPENCODE2.contains(&groups::RETENTION));
    let f = fixture();
    let mut sent = send("hello", "kept");
    sent["retention"] = json!(3600);
    f.call(&owner(), "session.send", sent)
        .await
        .unwrap_or_else(|refusal| panic!("OpenCode 2 refused retention: {refusal:?}"));
    let key = owner().session_ref().unwrap();
    let session = f.runner.session(&key).unwrap().unwrap();
    assert_eq!(session.retention, Some(3600));
    let sends: Vec<Value> = f.runner.store.read(&key, |tx| tx.sends()).unwrap();
    assert_eq!(sends.len(), 1, "{sends:?}");
}

/// Retirement erases per-session records of tool times and in-flight work. Delayed
/// writes, such as a tool provider answering after retirement, must not recreate them.
#[tokio::test]
async fn retiring_a_session_erases_refusals_report_acks_and_deferred_interrupts() {
    let f = fixture();
    f.call(
        &owner(),
        "session.send",
        send("hello", "retire-restart-records"),
    )
    .await
    .unwrap();
    f.host.answer(&f.host.only(), "done");
    let reference = owner().session_ref().unwrap();
    f.observe(&reference).await;
    let conn = rusqlite::Connection::open(f._dir.path().join("store.db")).unwrap();
    let inserts = [
        ("harness_runner_step_refusals", "INSERT INTO harness_runner_step_refusals(session_ref,run_id,reason,stored_at) VALUES (?1,'r','plan_stale',1)"),
        ("harness_runner_report_acks", "INSERT INTO harness_runner_report_acks(session_ref,key,restore_epoch,stored_at) VALUES (?1,'k',NULL,1)"),
        ("harness_runner_run_request_facts", "INSERT INTO harness_runner_run_request_facts(session_ref,run_id,first_request_seen,final_step,stored_at) VALUES (?1,'r',1,1,1)"),
        ("harness_runner_deferred_interrupts", "INSERT INTO harness_runner_deferred_interrupts(session_ref,run_id,intent) VALUES (?1,'r','{}')"),
        ("harness_runner_call_times", "INSERT INTO harness_runner_call_times(session_ref,call_key,dispatched_at,answered_at) VALUES (?1,'e1/call',1,2)"),
    ];
    for (_, insert) in inserts {
        conn.execute(insert, [&reference]).unwrap();
    }
    let mut session = f.runner.session(&reference).unwrap().unwrap();
    f.runner
        .retire(&reference, &mut session, f.runner.now())
        .unwrap();
    for (table, insert) in inserts {
        let left: u64 = conn
            .query_row(
                &format!("SELECT COUNT(*) FROM {table} WHERE session_ref=?1"),
                [&reference],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(left, 0, "retired session rows remain in {table}");
        let error = conn
            .execute(insert, [&reference])
            .expect_err("a late writer entered a retired session");
        assert!(
            error.to_string().contains("retired session writer"),
            "{table}: {error}"
        );
    }
}

#[tokio::test]
async fn opening_a_retired_store_fences_tables_created_by_late_migration_chains() {
    let f = fixture();
    f.call(&owner(), "session.send", send("hello", "late-table"))
        .await
        .unwrap();
    f.host.answer(&f.host.only(), "done");
    let reference = owner().session_ref().unwrap();
    f.observe(&reference).await;
    let mut session = f.runner.session(&reference).unwrap().unwrap();
    f.runner
        .retire(&reference, &mut session, f.runner.now())
        .unwrap();
    f.store.with_conn_fenced(|tx| {
        // A previous build had already retired a session and installed its fences,
        // but had no migration chain for this table.
        tx.execute_batch("DROP TABLE harness_runner_run_request_facts; DELETE FROM cortexkit_schema_version WHERE namespace='runner_run_request_facts';")?;
        let existing: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='trigger' AND name LIKE 'retention_%')", [], |row| row.get(0))?;
        assert!(existing);
        let retired: bool = tx.query_row("SELECT retired FROM runner_retention WHERE session=?1", [&reference], |row| row.get(0))?;
        assert!(retired);
        Ok(())
    }).unwrap();
    let _opened = store::Store::open(f.store.clone()).unwrap();
    let conn = rusqlite::Connection::open(f._dir.path().join("store.db")).unwrap();
    let error = conn.execute("INSERT INTO harness_runner_run_request_facts(session_ref,run_id,first_request_seen,final_step,stored_at) VALUES (?1,'run',1,1,1)", [&reference])
        .expect_err("a late-created table accepted a write for a retired session");
    assert!(
        error.to_string().contains("retired session writer"),
        "{error}"
    );
}

/// The stand-in billing reader has already consumed every published done record.
struct ReadEverything;

#[async_trait::async_trait]
impl crate::compaction::client::Transport for ReadEverything {
    async fn request(
        &self,
        _body: Vec<u8>,
        _budget: std::time::Duration,
    ) -> Result<Vec<u8>, crate::compaction::client::Error> {
        Ok(serde_json::to_vec(&json!({"result":{"watermark_ms":u64::MAX}})).unwrap())
    }
}

async fn expired_with_delete_pause() -> (
    crate::runner::stand_in::Fixture,
    String,
    String,
    tokio::sync::oneshot::Receiver<()>,
    tokio::sync::oneshot::Sender<()>,
) {
    let mut f = fixture();
    f.call(
        &owner(),
        "session.send",
        send("hello", "expire-at-recovery"),
    )
    .await
    .unwrap();
    f.handover_finished(&owner().session_ref().unwrap()).await;
    f.observe(&owner().session_ref().unwrap()).await;
    f.host.answer(&f.host.only(), "done");
    let reference = owner().session_ref().unwrap();
    f.observe(&reference).await;
    let mut session = f.runner.session(&reference).unwrap().unwrap();
    let lineage = session.lineage.clone();
    let server = f._dir.path().join("opencode2-server");
    std::fs::create_dir_all(server.join("data/opencode")).unwrap();
    session.content = Some(store::harness_content::ContentLocator::Opencode2 {
        server: server.to_string_lossy().into_owned(),
        session: session.host.as_ref().unwrap().native_id.0.clone(),
    });
    session.retention = Some(1);
    session.last_activity = f.runner.now() - 1_001;
    f.runner
        .store
        .write(&reference, |tx| tx.put_session(&session, f.runner.now()))
        .unwrap();
    f.restart();
    f.runner
        .enable_billing(f._dir.path(), Some(Arc::new(ReadEverything)))
        .unwrap();
    let (started, entered) = tokio::sync::oneshot::channel();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    *f.host.pause_next_delete.lock().unwrap() = Some((started, resumed));
    (f, reference, lineage, entered, resume)
}

#[tokio::test]
async fn expired_start_recovery_releases_the_session_lock_while_native_delete_waits() {
    let (f, reference, lineage, entered, resume) = expired_with_delete_pause().await;
    let recovery = tokio::spawn(f.runner.background_recovery());
    tokio::time::timeout(std::time::Duration::from_secs(2), entered)
        .await
        .expect("expiry never reached native delete")
        .unwrap();
    let available = tokio::time::timeout(
        std::time::Duration::from_millis(200),
        f.runner.lock(&reference),
    )
    .await
    .map(drop)
    .is_ok();
    resume.send(()).unwrap();
    recovery.await.unwrap();
    assert!(available, "native deletion held the expired session's lock");
    assert!(f.runner.cleanup_complete(&reference, &lineage).unwrap());
    assert!(f
        .runner
        .store
        .read(&reference, |tx| tx.tombstone_host_deleted(&lineage))
        .unwrap());
    assert!(f.host.session(|s| s.deleted));
}

#[tokio::test]
async fn expiry_does_not_commit_a_delete_receipt_for_a_session_changed_during_native_io() {
    let (f, reference, lineage, entered, resume) = expired_with_delete_pause().await;
    let recovery = tokio::spawn(f.runner.background_recovery());
    tokio::time::timeout(std::time::Duration::from_secs(2), entered)
        .await
        .expect("expiry never reached native delete")
        .unwrap();
    let guard = tokio::time::timeout(std::time::Duration::from_secs(1), f.runner.lock(&reference))
        .await
        .expect("delete held the session lock");
    let mut fresh = f.runner.session(&reference).unwrap().unwrap();
    fresh.lineage = format!("{lineage}-fresh");
    fresh.lineage_no += 1;
    fresh.expired_at = None;
    fresh.ended_reason = None;
    fresh.retention = None;
    f.runner
        .store
        .write(&reference, |tx| tx.put_session(&fresh, f.runner.now()))
        .unwrap();
    drop(guard);
    resume.send(()).unwrap();
    recovery.await.unwrap();
    let current = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(current.lineage, fresh.lineage);
    assert_eq!(current.expired_at, None, "the changed session was retired");
    assert!(
        !f.runner
            .store
            .read(&reference, |tx| tx.tombstone_host_deleted(&lineage))
            .unwrap(),
        "the stale host answer committed a deletion receipt"
    );
    let conn = rusqlite::Connection::open(f._dir.path().join("store.db")).unwrap();
    let tombstoned: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM harness_runner_tombstone WHERE session_ref=?1 AND lineage=?2)", rusqlite::params![reference, fresh.lineage], |r| r.get(0)).unwrap();
    assert!(
        !tombstoned,
        "cleanup wrote a tombstone for the changed lifetime"
    );
}
