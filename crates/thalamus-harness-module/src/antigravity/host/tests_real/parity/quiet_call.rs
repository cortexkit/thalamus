//! While a tool runs for long, the running turn hardly reads the agent's steps, and what
//! follows the tool's answer is still shown at once.
use super::facts::follow;
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_a_long_call_costs_few_reads_and_its_answer_shows_at_once() {
    let rig = Rig::new();
    let mut tools = hold_tools(&rig);
    let module = rig.start().await;
    let owner = rig.binding();
    let run = module
        .start_run(&owner, "long", "ANTIGRAVITY_ROUNDS please")
        .await;
    let mut subscription = module
        .runner
        .subscribe(&owner, &json!({"from": "start"}))
        .await
        .unwrap();
    let mut frames = Vec::new();
    let mut waits = Vec::new();
    for round in 1..=3 {
        called(&rig, round).await;
        let session = module.host.open_session(&owner.session_ref().unwrap());
        let session = session.unwrap();
        let live = session.live.lock().await.clone().unwrap();
        let reads = || live.gate.pace.reads.load(Ordering::Relaxed);
        tokio::time::sleep(Duration::from_secs(3)).await;
        let before = reads();
        tokio::time::sleep(Duration::from_secs(5)).await;
        let in_five_seconds = reads() - before;
        assert!(
            (3..=6).contains(&in_five_seconds),
            "round {round}: {in_five_seconds}"
        );

        // The answer comes right after a read, so the next regular one is a second away.
        let before = reads();
        while reads() == before {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let answered = std::time::Instant::now();
        // The answered call gives its permit back, so the next one waits at a gate of its own.
        std::mem::replace(&mut tools, hold_tools(&rig)).add_permits(1);
        follow(&module, &mut subscription, &mut frames, |frames| {
            let ended = |frame: &&Value| frame["event"]["type"] == "tool_finished";
            frames.iter().filter(ended).count() == round
        })
        .await;
        waits.push(answered.elapsed());
    }
    let status = settle(&module.runner, &owner, &run, 45).await;
    assert_eq!(status["state"], "completed", "{status}");
    eprintln!("from a call's answer to its event: {waits:?}");
    assert!(
        waits.iter().max().unwrap() < &Duration::from_millis(800),
        "{waits:?}"
    );
    module.stop().await;
}
