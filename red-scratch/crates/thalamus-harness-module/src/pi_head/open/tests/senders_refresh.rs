use super::{
    call_as, captures, core_turn, fixture, head_binding, head_plan, run_end, sqlite,
    start_real_pi_capturing, went_out,
};
use crate::runner::test_senders_refresh as probe;
use probe::{Case, ToolOrder};
use serde_json::{json, Value};

const TOOL: &str = "knowhow";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_senders_refresh_keeps_request_bytes() {
    compare_with_control(Case::Immediately).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_senders_refresh_notes_only() {
    compare_with_control(Case::NotesUntilRebuild).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_senders_refresh_immediate_catalog_change() {
    compare_with_control(Case::ImmediatelyWithCatalogChange).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_senders_refresh_pending_catalog_change() {
    compare_with_control(Case::NotesUntilRebuildWithCatalogChange).await;
}

async fn compare_with_control(refresh: Case) {
    let mut control: Option<(String, String)> = None;
    for case in [Case::Control, refresh] {
        let f = fixture();
        refresh.prepare_catalog(&f.provider, TOOL);
        let original = probe::with_sender(head_plan(false, false, false), false);
        f.source.plan_override.set(original.clone()).unwrap();
        let mut pi =
            start_real_pi_capturing(&f, &[], None, ("claude", "claude-opus-5-5"), true).await;
        let owner = head_binding(&pi.session, "prefrontal-core");
        let sender = head_binding(&pi.session, probe::SENDER);
        let runner = &f.endpoint.runner;
        call_as(
            runner,
            &owner,
            "session.adopt",
            json!({"send_id": "adopt", "plan": original}),
        )
        .await
        .unwrap();

        core_turn(
            runner,
            &owner,
            &mut pi,
            "first",
            "THINK_SIGNED:SENDERS Sender refresh first turn.",
        )
        .await;
        core_turn(runner, &owner, &mut pi, "second", probe::SECOND).await;
        let second = request(pi.port, 2);
        probe::assert_signed_request(second.as_bytes(), probe::SECOND);

        case.refresh(runner, &owner, &f.provider, TOOL, original)
            .await;
        case.assert_catalog_pending(runner, &owner);
        if case.is_control() {
            core_turn(runner, &owner, &mut pi, "new-note", probe::RENDERED).await;
        } else {
            probe::assert_old_template_refused(runner, &sender).await;
            let send = went_out(runner, &sender, &probe::template_send(true)).await;
            let status = run_end(runner, &owner, &send["run_id"]).await;
            assert_eq!(status["state"], "completed", "{case:?}: {status}");
        }
        let third = request(pi.port, 3);
        assert!(third.contains(probe::RENDERED), "{case:?}: {third}");
        if let Some((before, after)) = &control {
            probe::assert_same_request(before.as_bytes(), second.as_bytes(), probe::SECOND);
            case.assert_next_request(
                after.as_bytes(),
                third.as_bytes(),
                ToolOrder::ChangedToolLast,
            );
        } else {
            probe::assert_signed_request(third.as_bytes(), probe::RENDERED);
            control = Some((second, third));
        }
        case.assert_after_request(runner, &sqlite(&f), &owner);
    }
}

fn request(port: u16, count: usize) -> String {
    let requests: Vec<Value> = captures(port)
        .into_iter()
        .filter(|capture| {
            capture["path"]
                .as_str()
                .unwrap()
                .split('?')
                .next()
                .unwrap()
                .ends_with("/messages")
        })
        .collect();
    assert_eq!(requests.len(), count, "one model request per turn");
    requests.last().unwrap()["raw_body"]
        .as_str()
        .unwrap()
        .to_owned()
}
