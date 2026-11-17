//! A real Claude Code process whose stdin is absent at the checked write cannot
//! hold the prompt. Before handing the send back, both attempted deliveries must
//! establish that no prompt bytes were written.
use super::*;
use crate::claude_code::host::{DeliverPause, DELIVER_PAUSES};

fn pause(reference: &str) -> Arc<DeliverPause> {
    let pause = Arc::new(DeliverPause {
        reached: tokio::sync::Semaphore::new(0),
        go: tokio::sync::Semaphore::new(0),
    });
    DELIVER_PAUSES
        .lock()
        .unwrap()
        .insert(reference.into(), pause.clone());
    pause
}

#[tokio::test]
#[ignore = "needs Claude Code 2.1.326 in THALAMUS_CLAUDE_CODE_BIN and python3"]
async fn real_claude_code_no_stdin_twice_reads_not_delivered_and_never_writes_the_prompt() {
    let mut rig = Rig::start("real-claude-no-stdin").await;
    let binding = rig.binding("no-stdin");
    let reference = binding.session_ref().unwrap();
    let first = pause(&reference);
    let sending = tokio::spawn({
        let runner = rig.runner.clone();
        let binding = binding.clone();
        async move {
            runner.dispatch(&binding, &serde_json::to_vec(&json!({"method":"session.send", "params":{
                "send_id":"no-stdin", "prompt":"never put these words in a session", "model":model(), "plan":plan()
            }})).unwrap()).await.unwrap()
        }
    });
    tokio::time::timeout(std::time::Duration::from_secs(30), first.reached.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let session = rig.runner.session(&reference).unwrap().unwrap();
    rig.host.close_stdin(&session.key).await;
    let second = pause(&reference);
    first.go.add_permits(1);
    sending.await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(30), second.reached.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    rig.host.close_stdin(&session.key).await;
    second.go.add_permits(1);
    let answer = tokio::time::timeout(std::time::Duration::from_secs(20), async {
        loop {
            let answer = rig
                .call(
                    &binding,
                    "session.send_status",
                    json!({"send_id":"no-stdin"}),
                )
                .await;
            if answer["state"] == "not_delivered" {
                break answer;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("both checked writes proved no stdin");
    assert_eq!(answer["reason"], "handover_failed", "{answer}");
    let result = rig
        .call(&binding, "run.result", json!({"run_id":answer["run_id"]}))
        .await;
    assert_eq!(result["state"], "error", "{result}");
    assert_eq!(result["error"]["cause"], "no_stdin", "{result}");
    for restarted in [false, true] {
        if restarted {
            rig.restart().await;
            let later = rig.turn(&binding, json!({"send_id":"later", "prompt":"[[script:plain]] a later host takes this", "model":model()})).await;
            assert_eq!(later["state"], "completed", "{later}");
        }
        rig.runner.observe(&reference).await;
        rig.runner.observe(&reference).await;
        let session = rig.runner.session(&reference).unwrap().unwrap();
        if let Some(super::super::store::harness_content::ContentLocator::ClaudeCode {
            file, ..
        }) = session.content
        {
            assert!(!std::fs::read_to_string(file)
                .unwrap_or_default()
                .contains("never put these words in a session"));
        }
        assert_eq!(
            rig.call(
                &binding,
                "session.send_status",
                json!({"send_id":"no-stdin"})
            )
            .await,
            answer
        );
        assert!(rig.requests().iter().all(|request| !request
            .to_string()
            .contains("never put these words in a session")));
    }
    rig.host.shutdown().await;
}
