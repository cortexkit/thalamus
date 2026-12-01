use super::{plan, settle, Rig};
use crate::runner::test_senders_refresh as probe;
use probe::{Case, ToolOrder};
use serde_json::{json, Value};

pub(super) const LABEL: &str = "real-opencode2-senders-refresh";
const TOOL: &str = "knowhow";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_senders_refresh_keeps_request_bytes() {
    compare_with_control(Case::Immediately).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_senders_refresh_notes_only() {
    compare_with_control(Case::NotesUntilRebuild).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_senders_refresh_immediate_catalog_change() {
    compare_with_control(Case::ImmediatelyWithCatalogChange).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_senders_refresh_pending_catalog_change() {
    compare_with_control(Case::NotesUntilRebuildWithCatalogChange).await;
}

async fn compare_with_control(refresh: Case) {
    let mut control: Option<(String, String)> = None;
    for case in [Case::Control, refresh] {
        let rig = Rig::start_claude(LABEL).await;
        refresh.prepare_catalog(&rig.provider, TOOL);
        let owner = rig.binding("ses_senders_refresh");
        let mut sender = owner.clone();
        sender.principal = Some(subc_protocol::Principal::Reserved {
            module_id: probe::SENDER.into(),
        });
        let original = probe::with_sender(plan(&["aft", "prefrontal-core"]), false);
        let first = rig
            .turn(
                &owner,
                json!({
                    "prompt": "THINK_SIGNED:SENDERS Sender refresh first turn.", "send_id": "first",
                    "model": {"provider": "claude", "model": "claude-opus-5-5"}, "plan": original
                }),
            )
            .await;
        assert_eq!(first["state"], "completed", "{first}");
        let status = rig
            .turn(
                &owner,
                json!({"prompt": probe::SECOND, "send_id": "second"}),
            )
            .await;
        assert_eq!(status["state"], "completed", "{status}");
        let second = request(&rig, 2);
        probe::assert_signed_request(second.as_bytes(), probe::SECOND);

        case.refresh(&rig.runner, &owner, &rig.provider, TOOL, original)
            .await;
        case.assert_catalog_pending(&rig.runner, &owner);
        let status = if case.is_control() {
            rig.turn(
                &owner,
                json!({"prompt": probe::RENDERED, "send_id": "new-note"}),
            )
            .await
        } else {
            probe::assert_old_template_refused(&rig.runner, &sender).await;
            let run = rig
                .start_run_within(&sender, probe::template_send(true), 120)
                .await;
            settle(&rig.runner, &owner, &run, 120).await
        };
        assert_eq!(status["state"], "completed", "{case:?}: {status}");
        let third = request(&rig, 3);
        assert!(third.contains(probe::RENDERED), "{case:?}: {third}");
        if let Some((before, after)) = &control {
            probe::assert_same_request(before.as_bytes(), second.as_bytes(), probe::SECOND);
            case.assert_next_request(after.as_bytes(), third.as_bytes(), ToolOrder::Unchanged);
        } else {
            probe::assert_signed_request(third.as_bytes(), probe::RENDERED);
            control = Some((second, third));
        }
        case.assert_after_request(&rig.runner, &rig.store, &owner);
        rig.running.shutdown().await;
    }
}

fn request(rig: &Rig, count: usize) -> String {
    let requests: Vec<Value> = rig
        .captures()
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
