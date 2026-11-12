//! Statement stamps through the runner (compaction contract W3.5): a session continued
//! after a restore of an older store sends its provider a Setup before any notice or
//! ride, because only a Setup may lower the stamp the provider holds; a session moved to
//! a new history line for any other reason stays set up.
use super::*;
use crate::runner::lineage::LineMove;
use crate::runner::stand_in::{fixture, owner, Fixture};
use crate::runner::test_providers::{attach_to_runner, Mc};
use std::sync::atomic::Ordering;
use std::sync::Arc;

/// The worker plan, naming Magic Context as the session's compaction provider.
fn compacted_plan() -> Value {
    let mut plan = worker_plan();
    plan["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    plan
}

/// A runner whose host renders compaction, with `Mc` declaring statement stamps.
fn compacting() -> (Fixture, Arc<Mc>) {
    let f = fixture();
    f.host.compaction.store(true, Ordering::SeqCst);
    let mc = Arc::new(Mc::default());
    mc.provides
        .lock()
        .unwrap()
        .push(cortexkit_role_compaction::COMPACTION_STATEMENT_SEQ_PROVIDES.to_owned());
    attach_to_runner(&f.runner, &f.store, &mc);
    (f, mc)
}

fn key() -> String {
    owner().session_ref().unwrap()
}

/// One turn of the session; `plan` starts it.
async fn turn(f: &Fixture, plan: Option<Value>, send_id: &str) {
    let mut params = json!({"prompt": format!("prompt {send_id}"), "send_id": send_id,
        "model": {"provider": "anthropic", "model": "claude-opus-5-5"}});
    if let Some(plan) = plan {
        params["plan"] = plan;
    }
    f.call(&owner(), "session.send", params).await.unwrap();
    f.host.answer(&f.host.only(), &format!("answer {send_id}"));
    f.observe(&key()).await;
}

/// A model request of the session, with its ride and Setup as the step makes them.
async fn step(f: &Fixture) {
    f.runner
        .compaction_step(
            &key(),
            "surface",
            Some(("system", &serde_json::json!([]))),
            Some(f.clock.load(Ordering::SeqCst)),
            None,
        )
        .await
        .unwrap_or_else(|refusal| panic!("the step was refused: {refusal:?}"))
        .expect("the session is compacted");
}

/// The methods `mc` received, in order.
fn methods(mc: &Mc) -> Vec<String> {
    mc.calls
        .lock()
        .unwrap()
        .iter()
        .map(|call| call["method"].as_str().unwrap().to_owned())
        .collect()
}

/// A write of the session, then a wait long enough for the notice it starts, if any.
async fn written(f: &Fixture, mc: &Mc, expect_notice: bool) {
    let before = mc.calls_to("compaction.notice").len();
    f.runner.compaction_wrote(&key());
    let until = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    let settle = tokio::time::Instant::now() + std::time::Duration::from_millis(500);
    loop {
        let sent = mc.calls_to("compaction.notice").len() > before;
        let now = tokio::time::Instant::now();
        if sent || now >= until || (!expect_notice && now >= settle) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

fn stored(f: &Fixture) -> crate::neutral::store::Stored {
    f.runner
        .compaction()
        .unwrap()
        .sessions
        .store_for_test()
        .load(&key())
        .unwrap()
}

/// A set-up session with its notice sent.
async fn set_up(f: &Fixture, mc: &Mc) {
    turn(f, Some(compacted_plan()), "first").await;
    step(f).await;
    written(f, mc, true).await;
    assert_eq!(
        mc.calls_to("compaction.setup").len(),
        1,
        "{:?}",
        methods(mc)
    );
    assert!(
        !mc.calls_to("compaction.notice").is_empty(),
        "{:?}",
        methods(mc)
    );
    assert!(stored(f).setup.ready);
}

/// After a restore of an older store, the session's provider hears its Setup first: a
/// write before the session's next step sends no notice, and that step calls Setup before
/// it rides. Only the Setup status changed in the restore's write.
#[tokio::test]
async fn a_restored_sessions_first_statement_is_its_setup() {
    let (f, mc) = compacting();
    set_up(&f, &mc).await;
    let before = stored(&f);

    f.runner
        .continue_after_restore(&crate::high_water::runner_state::LostSession {
            session: key(),
            generation: 1,
            tag_floor: 0,
            notice_seq_floor: 0,
        })
        .unwrap();
    let after = stored(&f);
    assert!(!after.setup.ready, "the restore left the session set up");
    let mut unchanged = after.clone();
    unchanged.setup.ready = true;
    assert_eq!(
        unchanged, before,
        "the restore changed more than Setup's answer"
    );

    mc.calls.lock().unwrap().clear();
    turn(&f, None, "second").await;
    written(&f, &mc, false).await;
    assert!(
        methods(&mc).is_empty(),
        "a statement went out before the restored session's Setup: {:?}",
        methods(&mc)
    );
    step(&f).await;
    written(&f, &mc, true).await;
    let sent = methods(&mc);
    assert_eq!(
        sent.first().map(String::as_str),
        Some("compaction.setup"),
        "{sent:?}"
    );
    assert!(
        sent.iter().any(|method| method == "compaction.notice"),
        "{sent:?}"
    );
    let setup = &mc.calls_to("compaction.setup")[0]["params"];
    assert!(setup["statement_seq"].is_u64(), "{setup}");
}

/// A session moved to a new history line other than after a restore stays set up: its
/// next step sends no Setup.
#[tokio::test]
async fn a_line_move_that_is_not_a_restore_sends_no_new_setup() {
    let (f, mc) = compacting();
    set_up(&f, &mc).await;
    let before = stored(&f);
    let mut session = f.runner.session(&key()).unwrap().unwrap();
    let line = format!("{}-moved", session.lineage);
    f.runner
        .move_lineage(&key(), &mut session, line, LineMove::Plain)
        .unwrap();
    assert_eq!(stored(&f), before);

    mc.calls.lock().unwrap().clear();
    turn(&f, None, "second").await;
    step(&f).await;
    written(&f, &mc, true).await;
    let sent = methods(&mc);
    assert!(
        !sent.iter().any(|method| method == "compaction.setup"),
        "{sent:?}"
    );
    assert!(
        sent.iter().any(|method| method == "compaction.notice"),
        "{sent:?}"
    );
}
