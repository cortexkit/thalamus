//! A resume prompt that OpenCode keeps in the inbox without running it: the turn that its
//! post started failed before it took the prompt, and nothing wakes the session again.
use super::*;
use crate::opencode2::{resume::UNWOKEN, RESTART_PROMPT};

/// Start a turn, kill the server in the middle of its answer and reach the next server,
/// where the first `unwoken` posts of the resume prompt wake nothing. Answers the run and
/// OpenCode's session id.
async fn cut(rig: &Rig, binding: &crate::runner::Binding, unwoken: u32) -> (Value, String) {
    rig.runner.set_resume_after_restart(true);
    let recording = crate::opencode2::retry_observation::start().await;
    let run = started(
        rig,
        binding,
        json!({
            "prompt": "SLOW_STREAM an answer that is cut", "send_id": "cut",
            "model": model(), "plan": plan(&["prefrontal-core"])
        }),
    )
    .await;
    let native = native_of(rig, binding);
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        while !recording
            .rows(&native)
            .iter()
            .any(|row| row["event"]["type"] == "session.text.delta")
        {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the answer never began");
    UNWOKEN.lock().unwrap().insert(native.clone(), unwoken);
    let pid = rig.running.server_pid().await.unwrap();
    assert!(std::process::Command::new("kill")
        .args(["-KILL", &pid.to_string()])
        .status()
        .unwrap()
        .success());
    new_server(rig, pid).await;
    (run, native)
}

fn waits_in_inbox(rig: &Rig, native: &str) -> bool {
    server_api(rig, "GET", &format!("/api/session/{native}/inbox"), None)["data"]
        .to_string()
        .contains(&serde_json::to_string(RESTART_PROMPT).unwrap())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
#[cfg(unix)]
async fn real_opencode2_resumes_a_cut_turn_whose_prompt_waits_unwoken() {
    let rig = Rig::start("opencode2-resume-unwoken").await;
    let binding = rig.binding("ses_resume_unwoken");
    let (run, native) = cut(&rig, &binding, 2).await;
    let status = settle(&rig.runner, &binding, &run, 60).await;
    assert_eq!(status["state"], "completed", "{status}");
    let requests: Vec<Value> = rig
        .captures()
        .into_iter()
        .map(|row| row["body"].clone())
        .filter(|body| body.to_string().contains("an answer that is cut"))
        .collect();
    assert_eq!(requests.len(), 2, "{requests:?}");
    assert_eq!(requests[0], requests[1]);
    assert!(!waits_in_inbox(&rig, &native));
    rig.running.shutdown().await;
}

/// Stopping the run takes the prompt out of the inbox, where the next message would
/// otherwise run it first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
#[cfg(unix)]
async fn real_opencode2_a_stop_takes_back_a_resume_prompt_that_waits() {
    let rig = Rig::start("opencode2-stop-unwoken").await;
    let binding = rig.binding("ses_stop_unwoken");
    let (run, native) = cut(&rig, &binding, u32::MAX).await;
    tokio::time::timeout(std::time::Duration::from_secs(60), async {
        while !waits_in_inbox(&rig, &native) {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the resume prompt never reached the inbox");
    let before = rig.captures().len();
    rig.call(&binding, "run.cancel", json!({"run_id": run}))
        .await;
    let status = settle(&rig.runner, &binding, &run, 30).await;
    assert_eq!(status["state"], "cancelled", "{status}");
    assert!(!waits_in_inbox(&rig, &native));
    let next = rig
        .turn(
            &binding,
            json!({"prompt": "A question after the stop", "send_id": "next"}),
        )
        .await;
    assert_eq!(next["state"], "completed", "{next}");
    let after: Vec<_> = rig.captures().split_off(before);
    assert_eq!(after.len(), 1, "{after:?}");
    assert!(after[0]["body"]
        .to_string()
        .contains("A question after the stop"));
    rig.running.shutdown().await;
}
