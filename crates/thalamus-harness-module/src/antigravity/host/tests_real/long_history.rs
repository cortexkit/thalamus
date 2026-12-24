//! A chat whose agent holds more history than the gateway lets it go on with. The agent sends all
//! of it in every request until it writes a checkpoint of its own, and it does that by the usage it
//! is told. The stand-in always counts a few tokens, as Google does for pictures, so only the
//! gateway can tell the agent of a full context (`antigravity::gateway::intake`).
use super::*;
use crate::runner::store::harness_content::HarnessContent;

const TURNS: usize = 20;
/// The size of each answer in MiB. Under a view the agent is told to shorten its history past
/// 12 MiB, and without one past 64 MiB. Both chats get there in their thirteenth or fourteenth turn.
const UNDER_A_VIEW: usize = 1;
const WITHOUT_A_VIEW: usize = 5;

fn summaries(rig: &Rig) -> Vec<Value> {
    let text = std::fs::read_to_string(rig.out.join("summaries.jsonl")).unwrap();
    text.lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .filter(|summary| summary["title"] == false)
        .collect()
}

/// Grow a chat turn by turn, by `mib` MiB each, and answer what went to Google for each request,
/// and the turn after which the agent's journal first held a checkpoint.
async fn grow(
    rig: &Rig,
    module: &Module,
    binding: &crate::runner::Binding,
    plan: &Value,
    mib: usize,
) -> (Vec<Value>, usize) {
    let mut checkpoint = None;
    for turn in 0..TURNS {
        let prompt = format!("ANTIGRAVITY_LONG_ANSWER {turn:03} {mib} MiB");
        let id = format!("grow-{turn}");
        let run = module
            .start_run_planned(binding, &id, &prompt, plan.clone())
            .await;
        let ended = settle(&module.runner, binding, &run, 120).await;
        assert_eq!(ended["state"], "completed", "turn {turn}: {ended}");
        let reference = binding.session_ref().unwrap();
        let journal = module.host.journal(&reference).unwrap();
        let rows = journal.transcript_after(None).unwrap().unwrap();
        if checkpoint.is_none() && rows.iter().any(|row| row["kind"] == "checkpoint") {
            checkpoint = Some(turn);
        }
    }
    let sent = summaries(rig);
    for (at, summary) in sent.iter().enumerate() {
        let first = summary["first"].as_str().unwrap();
        println!(
            "request {at}: {} bytes, {} items, starts {:?}",
            summary["bytes"],
            summary["items"],
            first.chars().take(160).collect::<String>()
        );
    }
    let checkpoint = checkpoint.expect("the agent never wrote a checkpoint");
    println!("the agent wrote its first checkpoint in turn {checkpoint}");
    assert!(
        (8..TURNS - 4).contains(&checkpoint),
        "the checkpoint came in turn {checkpoint}"
    );
    (sent, checkpoint)
}

/// Under a view the gateway answers the checkpoint itself and puts every message back, so
/// the model never learns of it, and a cut of the view goes on as before.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_a_long_chat_goes_on_under_a_view() {
    use cortexkit_role_compaction::view::{Edit, EditOp, View};
    let rig = Rig::new();
    let module = rig.start().await;
    let mc = Arc::new(crate::runner::test_providers::Mc::default());
    crate::runner::test_providers::attach_to_runner(&module.runner, &rig.store, &mc);
    let binding = rig.binding();
    let mut managed = plan();
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let (sent, _) = grow(&rig, &module, &binding, &managed, UNDER_A_VIEW).await;
    // Nobody cut the chat yet, so each request holds all of it: the newest one is longer than
    // what the gateway once took from the agent.
    assert_eq!(sent.len(), TURNS, "the checkpoint went to Google");
    for (turn, request) in sent.iter().enumerate() {
        assert_eq!(request["items"], 2 * turn + 1, "turn {turn}");
        let first = request["first"].as_str().unwrap();
        assert!(!first.contains("CONTEXT_SUMMARY"), "turn {turn}");
        assert!(first.contains("ANTIGRAVITY_LONG_ANSWER 000"), "turn {turn}");
    }
    assert!(sent[TURNS - 1]["bytes"].as_u64().unwrap() > 17 << 20);

    let reference = binding.session_ref().unwrap();
    let session = module.host.open_session(&reference).unwrap();
    let rows = session.journal.transcript_after(None).unwrap().unwrap();
    let through = rows
        .iter()
        .rev()
        .filter(|row| row["kind"] == "model")
        .nth(2)
        .unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned();
    drop(session);
    let view = View::seal(1, vec![Edit::new(1, EditOp::Cut { through })]);
    let provider = provider(&binding);
    let answer = module
        .call(&provider, "session.apply_view", json!({ "view": view }))
        .await;
    assert_eq!(answer["answer"], "accepted", "{answer}");
    let run = module
        .start_run_planned(&binding, "after-cut", "ANTIGRAVITY_SAYS:Short.", managed)
        .await;
    let ended = settle(&module.runner, &binding, &run, 60).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    let last = summaries(&rig).pop().unwrap();
    assert!(last["bytes"].as_u64().unwrap() < 4 << 20, "{last}");
    module.stop().await;
}

/// Without a compaction provider the agent's checkpoint is the only way: the model writes it,
/// and from then on reads its own summary and what came after.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_a_long_chat_goes_on_by_the_agents_own_checkpoint() {
    let rig = Rig::new();
    let module = rig.start().await;
    let binding = rig.binding();
    let (sent, _) = grow(&rig, &module, &binding, &plan(), WITHOUT_A_VIEW).await;
    let asked = "You have been working on the task described above";
    let at = sent
        .iter()
        .position(|request| request["last"].as_str().unwrap().starts_with(asked))
        .expect("the model was never asked for a summary");
    assert!(sent[at]["bytes"].as_u64().unwrap() > 64 << 20);
    let next = &sent[at + 1];
    let first = next["first"].as_str().unwrap();
    assert!(first.contains("CONTEXT_SUMMARY"), "{next}");
    assert!(first.contains("STAND_IN_SUMMARY"), "{next}");
    let few_answers = 4 * WITHOUT_A_VIEW as u64;
    assert!(
        next["bytes"].as_u64().unwrap() < few_answers << 20,
        "{next}"
    );
    module.stop().await;
}
