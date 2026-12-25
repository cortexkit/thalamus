use super::*;
use crate::opencode2::endpoint::{ExecuteGate, EXECUTE_GATES};
use crate::runner::{RestartOfferGate, RESTART_OFFER_GATES};
use std::sync::Arc;

/// A tool execute can already be in the module when Pi dies, before the runner
/// takes the assistant reply that names it from Pi's journal. Releasing it while
/// the replacement has yet to ask for a step must not send it to the provider.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_hosted_pi_a_cut_execute_does_not_run_before_the_resumed_step() {
    use thalamus_harness::process_identity::signal_process;

    let rig = rig_recording(true).await;
    let provider = open_tests::provider(&rig.f);
    provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content":[{"type":"text","text":"RAN"}]}),
    );
    let hosted = rig.start().await;
    let runner = open_tests::runner(&rig.f);
    let core = rig.core();
    let reference = core.session_ref().unwrap();
    runner.set_resume_after_restart(true);
    rig.adopt(&runner, false).await;
    let watcher = runner.spawn_watcher();

    let (release_execute, execute_fate) = tokio::sync::watch::channel(None);
    let executing = Arc::new(tokio::sync::Notify::new());
    let answered = Arc::new(tokio::sync::Notify::new());
    EXECUTE_GATES.lock().unwrap().insert(
        reference.clone(),
        ExecuteGate {
            arrived: executing.clone(),
            release: execute_fate,
            answered: answered.clone(),
        },
    );
    let (release_restart, restart_fate) = tokio::sync::watch::channel(false);
    let restart = Arc::new(RestartOfferGate {
        arrived: tokio::sync::Notify::new(),
        release: restart_fate,
    });
    RESTART_OFFER_GATES
        .lock()
        .unwrap()
        .insert(reference.clone(), restart.clone());

    const PROMPT: &str = "TOOL_TURN before Pi is killed";
    let run = open_tests::went_out(
        &runner,
        &core,
        &json!({"send_id":"cut-tool", "prompt":PROMPT}),
    )
    .await;
    tokio::time::timeout(Duration::from_secs(60), executing.notified())
        .await
        .expect("Pi did not call the tool");
    EXECUTE_GATES.lock().unwrap().remove(&reference);
    let journal = std::fs::read_to_string(&rig.session_file).unwrap();
    let (mid, key) = journal
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .find_map(|row| {
            let mid = row["id"].as_str()?;
            let call = row["message"]["content"]
                .as_array()?
                .iter()
                .find(|block| block["type"] == "toolCall")?;
            let id = call["id"].as_str()?;
            Some((mid.to_owned(), format!("{}/{mid}/{id}", rig.session)))
        })
        .expect("Pi stores the assistant reply before executing its call");
    assert!(runner.tool_call_record(&reference, &key).unwrap().is_none());
    let pid = running_pid(&rig.data).unwrap();
    let old = read_identity(pid).unwrap().unwrap();
    assert!(matches!(signal_process(&old, libc::SIGKILL), Ok(true)));
    tokio::time::timeout(Duration::from_secs(60), restart.arrived.notified())
        .await
        .expect("Pi did not reach the restart offer");
    assert!(runner.waits_for_restart(&reference).unwrap());
    let had_reply = runner.message_stored(&reference, &mid).unwrap();
    eprintln!("Pi had indexed the cut reply before the restart offer: {had_reply}");

    release_execute.send_replace(Some(true));
    tokio::time::timeout(Duration::from_secs(60), answered.notified())
        .await
        .expect("the held Pi call was not answered");
    let bash_keys = || {
        provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(provider, body)| provider == "aft" && body["name"] == "bash")
            .map(|(_, body)| body["call_key"].clone())
            .collect::<Vec<_>>()
    };
    assert!(bash_keys().is_empty(), "the cut Pi step's call ran");
    assert!(runner.tool_call_record(&reference, &key).unwrap().is_none());
    assert!(
        runner.excluded_host_message(&reference, &mid).unwrap(),
        "the cut reply remained in the replacement request's history"
    );

    RESTART_OFFER_GATES.lock().unwrap().remove(&reference);
    release_restart.send_replace(true);
    let end = ended(&runner, &core, &run["run_id"], 60).await;
    assert_eq!(end["state"], "completed", "{end}");
    let keys = bash_keys();
    assert_eq!(
        keys.len(),
        1,
        "only the replacement step should execute a call: {keys:?}"
    );
    assert_ne!(keys[0], key);
    let requests: Vec<_> = open_tests::captures(rig.mock.1)
        .into_iter()
        .filter(|capture| capture["body"]["messages"].to_string().contains(PROMPT))
        .collect();
    assert!(
        requests.len() >= 2,
        "the cut step did not reach the model twice"
    );
    assert_eq!(
        requests[0]["raw_body"].as_str().expect("raw capture"),
        requests[1]["raw_body"].as_str().expect("raw capture"),
        "the resumed Pi request differed from the cut request"
    );
    watcher.abort();
    hosted.shutdown().await;
}
