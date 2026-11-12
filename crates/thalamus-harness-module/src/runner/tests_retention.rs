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

/// Retirement erases pending step refusals, queued-report acknowledgements and native
/// Stop intents, and fences late writers off all three session-owned tables.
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
        ("harness_runner_deferred_interrupts", "INSERT INTO harness_runner_deferred_interrupts(session_ref,run_id,intent) VALUES (?1,'r','{}')"),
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
