//! Antigravity 1.6.1 can write its own checkpoint before Magic Context has cut the chat:
//! after a reply that reports a nearly full context, one long prompt is enough. Its later
//! requests carry only its summary, and the gateway puts every message back.
use super::*;
use crate::runner::store::harness_content::HarnessContent;
use cortexkit_role_compaction::view::{Edit, EditOp, View};

const LONG: usize = 188_000;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Antigravity 1.6.1 in THALAMUS_ANTIGRAVITY_BIN, the module image and python3"]
async fn real_antigravity_checkpoint_before_the_first_cut_keeps_every_message() {
    let rig = Rig::new();
    let module = rig.start().await;
    let mc = Arc::new(crate::runner::test_providers::Mc::default());
    crate::runner::test_providers::attach_to_runner(&module.runner, &rig.store, &mc);
    let binding = rig.binding();
    let mut managed = plan();
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let mut long = format!("LONG_PROMPT {}", "ordinary words ".repeat(LONG / 15));
    long.truncate(LONG);
    let long = long.trim_end().to_owned();
    let turn = async |id: &str, prompt: &str| {
        let from = rig.requests().len();
        let run = module
            .start_run_planned(&binding, id, prompt, managed.clone())
            .await;
        let ended = settle(&module.runner, &binding, &run, 60).await;
        assert_eq!(ended["state"], "completed", "{id}: {ended}");
        let mut planners = planners_from(&rig, from);
        assert_eq!(planners.len(), 1, "{id}");
        planners.pop().unwrap()["contents"].clone()
    };
    turn("first", "SHORT_PROMPT ANTIGRAVITY_REPORTS_200K").await;
    let second = turn("second", &long).await;
    let session = module
        .host
        .open_session(&binding.session_ref().unwrap())
        .unwrap();
    let checkpoint = || {
        let rows = session.journal.transcript_after(None).unwrap().unwrap();
        rows.iter().position(|row| row["kind"] == "checkpoint")
    };
    // 1.5.29 writes no checkpoint here.
    let wrote = checkpoint().is_some();
    assert_eq!(wrote, rig.config.version != "1.5.29");
    let third = turn("third", "AFTER_CHECKPOINT").await;
    // Each request starts with the one before it, so the provider's cache keeps matching.
    for (earlier, later) in [(&second, &third)] {
        let (earlier, later) = (earlier.as_array().unwrap(), later.as_array().unwrap());
        assert_eq!(later[..earlier.len()], earlier[..]);
    }
    let text = third.to_string();
    assert!(!text.contains("CONTEXT_SUMMARY"));
    for prompt in ["SHORT_PROMPT", "LONG_PROMPT", "AFTER_CHECKPOINT"] {
        assert_eq!(text.matches(prompt).count(), 1, "{prompt}");
    }

    // The first cut then leaves out what it covers, as in a chat without a checkpoint.
    let through = history::mid(1);
    let view = View::seal(1, vec![Edit::new(1, EditOp::Cut { through })]);
    let answer = module
        .call(
            &provider(&binding),
            "session.apply_view",
            json!({ "view": view }),
        )
        .await;
    assert_eq!(answer["answer"], "accepted", "{answer}");
    let cut = turn("fourth", "AFTER_CUT").await.to_string();
    assert!(!cut.contains("SHORT_PROMPT") && !cut.contains("CONTEXT_SUMMARY"));
    assert!(cut.contains("LONG_PROMPT") && cut.contains("AFTER_CHECKPOINT"));
    drop(session);
    module.stop().await;
}
