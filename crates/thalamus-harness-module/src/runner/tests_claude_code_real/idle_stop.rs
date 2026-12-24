//! A chat whose Claude Code was stopped because the chat stood idle for long.
use super::*;
use crate::runner::host::Host as _;
use std::time::{Duration, Instant};

/// How long the next message may wait longer than usual because its process was stopped.
const START_WAIT: Duration = Duration::from_secs(3);
const ROWS: usize = 5_000;

/// Send `words` and answer how long it took until the model was asked.
async fn asked_after(rig: &Rig, binding: &super::super::Binding, words: &str) -> Duration {
    let sent = Instant::now();
    let prompt = format!("[[script:plain]] {words}");
    let mut send = json!({"prompt": prompt, "send_id": words, "model": model()});
    if words == "WORDS-FIRST" {
        send["plan"] = plan();
    }
    let run = rig.start_run(binding, send).await;
    while !rig
        .requests()
        .iter()
        .any(|request| request["messages"].to_string().contains(words))
    {
        assert!(
            sent.elapsed() < Duration::from_secs(90),
            "{words} never reached the model"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let waited = sent.elapsed();
    let ended = settle(&rig.runner, binding, &run, 90).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    waited
}

/// Append copies of the chat's last question and answer to its stopped session file until it
/// holds [`ROWS`] more messages.
fn fill(file: &Path) {
    let text = std::fs::read_to_string(file).unwrap();
    let rows: Vec<Value> = text
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let last = |kind: &str| rows.iter().rfind(|row| row["type"] == kind).unwrap();
    let (question, answer) = (last("user"), last("assistant"));
    let mut parent = answer["uuid"].clone();
    let mut added = String::new();
    for n in 0..ROWS {
        let mut row = if n % 2 == 0 { question } else { answer }.clone();
        let id = uuid::Uuid::new_v4().to_string();
        row["parentUuid"] = parent;
        row["uuid"] = json!(id);
        // No recorded model request holds a copied row.
        row.as_object_mut().unwrap().remove("requestRef");
        row["message"]["content"] = if n % 2 == 0 {
            row["turnAttributionKey"] = json!(id);
            row["promptId"] = json!(uuid::Uuid::new_v4());
            json!(format!("Question {n} of a long chat."))
        } else {
            row["message"]["id"] = json!(format!("msg_long_{n:05}"));
            row["requestId"] = json!(format!("req_long_{n:05}"));
            json!([{"type": "text", "text": format!("Answer {n} of a long chat.")}])
        };
        parent = row["uuid"].clone();
        added.push_str(&format!("{row}\n"));
    }
    // Claude Code goes on from the row that the last such line names.
    if let Some(leaf) = rows.iter().rfind(|row| row["type"] == "last-prompt") {
        let mut leaf = leaf.clone();
        leaf["leafUuid"] = parent;
        added.push_str(&format!("{leaf}\n"));
    }
    std::fs::write(file, text + &added).unwrap();
}

/// A chat of 5,000 stored messages reads the same while its process is stopped, no read
/// starts it, and the next message waits for it only shortly. The same after a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_a_long_idle_chat_goes_on_soon_after_its_process_stopped() {
    let mut rig = Rig::start("real-claude-code-idle-stop").await;
    let binding = rig.binding("cc-idle-stop");
    let reference = binding.session_ref().unwrap();
    asked_after(&rig, &binding, "WORDS-FIRST").await;
    let file = media::session_file(&rig, &reference);
    rig.host.shutdown().await;
    fill(&file);
    rig.restart().await;
    asked_after(&rig, &binding, "WORDS-SETTLE").await;
    let sent = rig.requests().pop().unwrap()["messages"].to_string();
    assert!(sent.contains("Question 0 of") && sent.contains(&format!("Answer {} of", ROWS - 1)));

    let (mut running, mut stopped) = (Vec::new(), Vec::new());
    for round in 0..3 {
        running.push(asked_after(&rig, &binding, &format!("WORDS-RUNNING-{round}")).await);
        let read = json!({"limit": 20, "media": "blocks"});
        let before = rig.call(&binding, "session.history", read.clone()).await;
        rig.runner.idle_for_long(&reference).await;
        assert!(rig.host.running_processes().is_empty());
        if round == 2 {
            rig.restart().await;
        }
        let after = rig.call(&binding, "session.history", read).await;
        assert_eq!(after["messages"], before["messages"]);
        assert!(
            rig.host.running_processes().is_empty(),
            "a read or a restart started the process"
        );
        stopped.push(asked_after(&rig, &binding, &format!("WORDS-STOPPED-{round}")).await);
    }
    eprintln!("send to model request, {ROWS} messages: running {running:?}, stopped {stopped:?}");
    let longest = |waits: &[Duration]| *waits.iter().max().unwrap();
    assert!(
        longest(&stopped) < longest(&running) + START_WAIT,
        "running {running:?}, stopped {stopped:?}"
    );
}
