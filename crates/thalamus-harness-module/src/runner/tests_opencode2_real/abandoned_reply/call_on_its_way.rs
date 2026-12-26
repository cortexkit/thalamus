//! A call on its way into the module when its server is killed. OpenCode shows a call
//! running before the call's `execute` reaches the module, so a kill can land while the
//! module has no record of the call. The seal then finds no call in flight and the run
//! takes its cut step again (ARCHITECTURE.md, Lifecycle, Stop), which asks for the call
//! anew. The call from the cut step must therefore never run, whichever way its `execute`
//! ends.
use super::*;
use crate::opencode2::endpoint::{ExecuteGate, EXECUTE_GATES};
use std::time::Duration;

const PROMPT: &str = "TOOL_TURN on its way in.";

/// A run whose server was killed while its call's `execute` was held on its way into the
/// module ([`EXECUTE_GATES`]).
struct OnItsWay {
    run: Value,
    reference: String,
    /// The reply the cut step was writing, which holds the call.
    mid: String,
    call_key: String,
    /// Lets the held `execute` go on (`Some(true)`) or drops it (`Some(false)`).
    release: tokio::sync::watch::Sender<Option<bool>>,
    /// Told once the held `execute` was answered.
    answered: Arc<tokio::sync::Notify>,
}

/// The keys the provider was sent each `bash` call under, in order.
fn bash_keys(rig: &Rig) -> Vec<String> {
    rig.provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|(module, body)| module == "aft" && body["name"] == "bash")
        .map(|(_, body)| body["call_key"].as_str().unwrap_or_default().to_owned())
        .collect()
}

/// Start a turn whose `bash` call the provider answers at once, hold the call's first
/// `execute` before the module looks at it, and kill the server there.
async fn killed_with_the_call_on_its_way(
    rig: &Rig,
    binding: &super::super::super::Binding,
) -> OnItsWay {
    let reference = binding.session_ref().unwrap();
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "RAN"}]}),
    );
    let (release, fate) = tokio::sync::watch::channel(None);
    let arrived = Arc::new(tokio::sync::Notify::new());
    let answered = Arc::new(tokio::sync::Notify::new());
    EXECUTE_GATES.lock().unwrap().insert(
        reference.clone(),
        ExecuteGate {
            arrived: arrived.clone(),
            release: fate,
            answered: answered.clone(),
        },
    );
    let run = started(
        rig,
        binding,
        json!({"prompt": PROMPT, "send_id": "on-its-way",
            "model": model(), "plan": plan(&["aft", "prefrontal-core"])}),
    )
    .await;
    tokio::time::timeout(Duration::from_secs(60), arrived.notified())
        .await
        .expect("the call's execute never reached the module");
    // Only this first `execute` is held: the resumed step's call goes through.
    EXECUTE_GATES.lock().unwrap().remove(&reference);
    let native = native_of(rig, binding);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let reply = loop {
        if let Some(reply) = rows(rig, &native).into_iter().find(runs_a_call) {
            break reply;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "OpenCode never showed the call running: {:?}",
            rows(rig, &native)
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let mid = reply["id"].as_str().unwrap().to_owned();
    let call_id = reply["content"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["type"] == "tool" && item["state"]["status"] == "running")
        .and_then(|item| item["id"].as_str())
        .unwrap();
    let call_key = format!("{mid}/{call_id}");
    assert!(
        rig.runner
            .open_tool_calls_of(&reference)
            .unwrap()
            .is_empty(),
        "the module recorded the held call"
    );
    let pid = rig.running.server_pid().await.unwrap();
    assert!(std::process::Command::new("kill")
        .args(["-KILL", &pid.to_string()])
        .status()
        .unwrap()
        .success());
    new_server(rig, pid).await;
    OnItsWay {
        run,
        reference,
        mid,
        call_key,
        release,
        answered,
    }
}

/// The resumed run asked for the call anew and the provider ran only that call, once.
fn assert_ran_once_after_the_cut(rig: &Rig, cut: &OnItsWay) {
    let sent = bash_keys(rig);
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert!(
        !sent[0].starts_with(&cut.mid),
        "the cut step's call ran: {sent:?}"
    );
    assert!(
        !rig.runner.message_stored(&cut.reference, &cut.mid).unwrap(),
        "the cut reply was stored"
    );
}

/// The `execute` never got into the module: the run takes its step again, and only the
/// resumed step's call runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_call_on_its_way_in_at_a_kill_never_runs() {
    let rig = Rig::start("real-opencode2-call-on-its-way").await;
    let binding = rig.binding("ses_callonitsway");
    let cut = killed_with_the_call_on_its_way(&rig, &binding).await;
    cut.release.send_replace(Some(false));
    tokio::time::timeout(Duration::from_secs(60), cut.answered.notified())
        .await
        .expect("the held execute was never answered");
    let status = settle(&rig.runner, &binding, &cut.run, 90).await;
    assert_resumed(&rig, &binding, &cut.run, &status, PROMPT);
    assert_ran_once_after_the_cut(&rig, &cut);
    rig.running.shutdown().await;
}

/// The `execute` gets into the module only once the seal has cut its run, which waits to
/// take its step again: it is answered that the call did not run, and nothing reaches the
/// provider. Then only the resumed step's call runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_call_let_in_after_its_step_was_cut_never_runs() {
    use std::sync::atomic::Ordering;
    let rig = Rig::start("real-opencode2-call-let-in-late").await;
    let binding = rig.binding("ses_callletinlate");
    // Keep the cut run waiting, as it does until its host is asked to take the step again.
    rig.runner.restart_shutdown.store(true, Ordering::Release);
    let cut = killed_with_the_call_on_its_way(&rig, &binding).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    while !rig.runner.waits_for_restart(&cut.reference).unwrap() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the seal never cut the run"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    cut.release.send_replace(Some(true));
    tokio::time::timeout(Duration::from_secs(60), cut.answered.notified())
        .await
        .expect("the held execute was never answered");
    assert_eq!(
        bash_keys(&rig),
        Vec::<String>::new(),
        "the cut step's call ran"
    );
    assert!(
        rig.runner
            .open_tool_calls_of(&cut.reference)
            .unwrap()
            .is_empty(),
        "the cut step's call was recorded as sent"
    );
    rig.runner.restart_shutdown.store(false, Ordering::Release);
    let status = settle(&rig.runner, &binding, &cut.run, 90).await;
    assert_resumed(&rig, &binding, &cut.run, &status, PROMPT);
    assert_ran_once_after_the_cut(&rig, &cut);
    rig.running.shutdown().await;
}

/// A durable resume trigger is not yet a new model step. Release the previous server's
/// execute in between, while the runner still hasn't seen the reply that names it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_call_let_in_before_the_resumed_step_never_runs() {
    // On a slow machine the runner can have read the reply before it offers to go on.
    for _ in 0..3 {
        if let_in_before_the_resumed_step().await {
            return;
        }
    }
    panic!("the runner always knew the cut reply's id before it offered to go on");
}

/// `false` when the runner already knew the reply, so that this showed nothing.
async fn let_in_before_the_resumed_step() -> bool {
    use crate::runner::{RestartOfferGate, RESTART_OFFER_GATES};
    let rig = Rig::start("real-opencode2-call-before-resumed-step").await;
    let binding = rig.binding("ses_callbeforeresume");
    let reference = binding.session_ref().unwrap();
    let (release, fate) = tokio::sync::watch::channel(false);
    let gate = Arc::new(RestartOfferGate {
        arrived: tokio::sync::Notify::new(),
        release: fate,
    });
    RESTART_OFFER_GATES
        .lock()
        .unwrap()
        .insert(reference.clone(), gate.clone());
    let cut = killed_with_the_call_on_its_way(&rig, &binding).await;
    tokio::time::timeout(Duration::from_secs(60), gate.arrived.notified())
        .await
        .expect("the restart offer never reached the host boundary");
    assert!(rig.runner.waits_for_restart(&reference).unwrap());
    let known = rig.runner.message_stored(&reference, &cut.mid).unwrap()
        || rig
            .runner
            .excluded_host_message(&reference, &cut.mid)
            .unwrap();
    if known {
        RESTART_OFFER_GATES.lock().unwrap().remove(&reference);
        release.send_replace(true);
        cut.release.send_replace(Some(true));
        rig.running.shutdown().await;
        return false;
    }

    cut.release.send_replace(Some(true));
    tokio::time::timeout(Duration::from_secs(60), cut.answered.notified())
        .await
        .expect("the held execute was never answered");
    assert!(bash_keys(&rig).is_empty(), "the cut step's call ran");
    assert!(
        rig.runner
            .tool_call_record(&reference, &cut.call_key)
            .unwrap()
            .is_none(),
        "the cut step's call was recorded"
    );

    RESTART_OFFER_GATES.lock().unwrap().remove(&reference);
    release.send_replace(true);
    let status = settle(&rig.runner, &binding, &cut.run, 90).await;
    assert_resumed(&rig, &binding, &cut.run, &status, PROMPT);
    assert_ran_once_after_the_cut(&rig, &cut);
    rig.running.shutdown().await;
    true
}
