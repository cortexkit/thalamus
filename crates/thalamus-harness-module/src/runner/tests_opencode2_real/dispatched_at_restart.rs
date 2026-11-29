// These cases need a working Windows token reader: the bridge currently treats
// its inherited Win32 handle as a Unix file descriptor.
#![cfg(not(windows))]

use super::*;
use crate::runner::store::tool_call_records::CallState;
use std::{sync::atomic::Ordering, time::Duration};
use subc_protocol::manifest::ExecutionMode;

/// A mutating call recorded just before the module stops never reaches its provider.
/// When the same server reconnects, its turn can continue despite the long call deadline.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.2 in THALAMUS_OPENCODE2_BIN and a holder image; loopback stand-in model and provider"]
async fn real_opencode2_an_undelivered_dispatch_is_answered_after_restart() {
    let mut rig = Rig::start("real-opencode2-undelivered-tool").await;
    *rig.provider.execution_modes.lock().unwrap() =
        vec![("aft".into(), "bash".into(), ExecutionMode::Mutating)];
    rig.provider
        .undelivered_tools
        .lock()
        .unwrap()
        .insert(("aft".into(), "bash".into()));
    rig.provider
        .withdraw_replies
        .lock()
        .unwrap()
        .insert("aft".into(), [Ok(json!({"answer":"withdrawn"}))].into());
    let binding = rig.binding("ses_undelivered_tool");
    let reference = binding.session_ref().unwrap();
    let started = rig
        .call(
            &binding,
            "session.send",
            json!({
                "prompt":"TOOL_TURN interrupted at dispatch.", "send_id":"undelivered",
                "model":model(), "plan":plan(&["aft", "prefrontal-core"]),
            }),
        )
        .await;
    let run_id = started["run_id"].clone();
    assert!(run_id.is_string(), "{started}");
    tokio::time::timeout(Duration::from_secs(30), async {
        while rig.provider.undelivered_count.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("the model did not attempt the tool dispatch");
    let records = rig.runner.open_tool_calls_of(&reference).unwrap();
    let [record] = records.as_slice() else {
        panic!("expected one unanswered dispatch: {records:?}");
    };
    assert_eq!(record.state, CallState::Dispatched);
    assert_eq!(record.execution_mode.as_deref(), Some("mutating"));
    assert_eq!(record.dispatches, 1);
    assert!(record.deadline_at > crate::now().0 + 60_000);
    let pid = rig.running.server_pid().await.expect("a running server");
    let holder = held_record(&rig).holder;

    // Leave the old transport's undelivered request unanswered. The kept server
    // must ask the new module for the result of the already recorded call.
    rig.running.stop_serving();
    rig.restart_keeping_hosts(None).await.unwrap();
    assert_eq!(rig.running.server_pid().await, Some(pid));
    assert_eq!(held_record(&rig).holder, holder);
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if rig.captures().iter().any(|request| {
                request["body"]["messages"]
                    .to_string()
                    .contains("did not run, so it is safe to repeat")
            }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("no model request carried the did-not-run tool result within ten seconds of restart");
    let status = settle(&rig.runner, &binding, &run_id, 15).await;
    assert_eq!(status["state"], "completed", "{status}");
    {
        let requests = rig.provider.requests.lock().unwrap();
        assert!(!requests
            .iter()
            .any(|(module, body)| module == "aft" && body["name"] == "bash"));
        let withdrawals: Vec<_> = requests
            .iter()
            .filter(|(module, body)| module == "aft" && body["name"] == "tool.withdraw")
            .collect();
        assert_eq!(withdrawals.len(), 1, "{withdrawals:?}");
        assert_eq!(
            withdrawals[0].1["arguments"]["call_key"],
            record.provider_key
        );
    }
    assert_eq!(rig.provider.undelivered_count.load(Ordering::SeqCst), 1);
    rig.running.shutdown().await;
}
