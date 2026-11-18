//! Completeness of a reply written by real Claude Code one content-block row at a time.

use super::*;
use std::sync::Mutex;

#[derive(Clone, Default)]
struct Logs(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Logs {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Empty reasoning under `display: "updates"` is still a stored thinking block. Its
/// following tool block must belong to the same indexed reply without invalidating reads
/// or either of the two subscriptions following the session.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.326 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_thinking_updates_indexes_the_whole_reply_once() {
    let logs = Logs::default();
    let writer = logs.clone();
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .try_init()
        .expect("the real-host proof runs in its own nextest process");

    let rig = Rig::start("real-claude-code-whole-reply").await;
    let routed = rig.route_through_gateway().await;
    let binding = rig.binding("cc-whole-reply");
    routed.answer([named_reply("msg_ready", "Ready.")]);
    let ready = rig
        .turn(
            &binding,
            json!({"prompt":"get ready","send_id":"ready",
        "model":model(),"plan":plan()}),
        )
        .await;
    assert_eq!(ready["state"], "completed", "{ready}");
    let version = rig.call(&binding, "session.head", json!({})).await["history_version"].clone();
    let mut first = live::Watch::live(&rig, &binding).await;
    let mut second = live::Watch::live(&rig, &binding).await;
    *routed.upstream.pace.lock().unwrap() = Some(std::time::Duration::from_millis(40));
    routed.answer([
        crate::claude_code::gateway::tests::thinking_updates_reply("msg_updates"),
        named_reply("msg_done", "Echo finished."),
    ]);
    let run = rig
        .start_run(
            &binding,
            json!({"prompt":"think then call echo",
        "send_id":"updates","model":model()}),
        )
        .await;
    first.until_ended(&rig, &run).await;
    second.until_ended(&rig, &run).await;
    let status = rig
        .call(&binding, "run.status", json!({"run_id":run}))
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    for watch in [&first, &second] {
        for kind in [
            "message_started",
            "message_finished",
            "tool_started",
            "tool_finished",
        ] {
            assert_eq!(
                watch
                    .events()
                    .iter()
                    .filter(|event| { event["mid"] == "msg_updates" && event["type"] == kind })
                    .count(),
                1,
                "{kind}: {:#?}",
                watch.events()
            );
        }
    }
    let read = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal":1,"limit":50}),
        )
        .await;
    let replies: Vec<_> = entries(&read)
        .into_iter()
        .filter(|entry| entry["mid"] == "msg_updates")
        .collect();
    assert_eq!(replies.len(), 1, "{read}");
    assert_eq!(
        replies[0]["message"],
        json!({"role":"assistant","content":[
            {"type":"thinking","thinking":"","signature":"standin-updates-signature"},
            {"type":"tool_use","id":"toolu_updates","name":"echo","input":{"text":"hi"}}
        ]}),
        "{read}"
    );
    let head = rig.call(&binding, "session.head", json!({})).await;
    assert_eq!(head["history_version"], version, "{head}");

    let body = {
        let received = routed.upstream.received.lock().unwrap();
        let request = &received[1];
        let body: Value = serde_json::from_slice(&request.body).unwrap();
        assert_eq!(
            body["thinking"],
            json!({"type":"adaptive","display":"updates"})
        );
        assert!(request.headers["anthropic-beta"]
            .to_str()
            .unwrap()
            .contains("thinking-display-updates-2026-08-18"));
        body
    };

    let reference = binding.session_ref().unwrap();
    let locator = rig
        .runner
        .store
        .snapshot(&reference, |tx| tx.content_locator())
        .unwrap()
        .unwrap();
    let super::super::store::harness_content::ContentLocator::ClaudeCode { file, .. } = locator
    else {
        panic!("not a Claude Code session")
    };
    let rows: Vec<Value> = std::fs::read_to_string(file)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .filter(|row| row["type"] == "assistant" && row["message"]["id"] == "msg_updates")
        .collect();
    assert_eq!(rows.len(), 2, "{rows:#?}");
    for (row, kind) in rows.iter().zip(["thinking", "tool_use"]) {
        assert_eq!(
            row["message"]["content"].as_array().unwrap().len(),
            1,
            "{row}"
        );
        assert_eq!(row["message"]["content"][0]["type"], kind, "{row}");
        assert_eq!(row["message"]["stop_reason"], "tool_use", "{row}");
    }
    rig.host.shutdown().await;
    let log = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
    for forbidden in ["rewrote the newest messages", "a numbered message changed"] {
        assert!(!log.contains(forbidden), "{forbidden}: {log}");
    }
    println!(
        "THINKING_UPDATES_TURN_ENDS {}",
        json!(log
            .lines()
            .filter(|line| line.contains("Claude Code event") && line.contains("TurnEnded"))
            .collect::<Vec<_>>())
    );
    println!("THINKING_UPDATES_PROOF native_rows={} indexed_replies={} history_version={} subscribers=2 rewrite_logs=0 thinking={}",
        json!(rows.iter().map(|row| json!({"timestamp":row["timestamp"],
            "blocks":row["message"]["content"],"stop_reason":row["message"]["stop_reason"]})).collect::<Vec<_>>()),
        replies.len(), version, body["thinking"]);
}
