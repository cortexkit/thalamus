//! A reply that names the output of a tool by the number the model saw before it.
use super::numbers::number;
use super::*;
use crate::runner::output_ref_samples::{check, Cited, NEVER_SHOWN};

/// The app gets the output of the call that the number named in the reply's own request, as the
/// tool gave it. The number before the person's words and one that was never shown name none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_shows_the_output_that_a_reply_names() {
    let rig = Rig::new();
    let mc = Arc::new(crate::runner::test_providers::Mc::default());
    let module = rig.start().await;
    crate::runner::test_providers::attach_to_runner(&module.runner, &rig.store, &mc);
    let owner = rig.binding();
    let mut managed = plan();
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let run = module
        .start_run_planned(&owner, "call", PROMPT, managed)
        .await;
    let ended = settle(&module.runner, &owner, &run, 60).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    let planners = planners_from(&rig, 0);
    let after = planners.last().unwrap();
    let (output, prompt) = (number(after, "ECHO_RECOVERED"), number(after, PROMPT));

    let words = "The tool said this";
    let says =
        format!("ANTIGRAVITY_SAYS:{words}: $$tc({output}) $$tc({prompt}) $$tc({NEVER_SHOWN})");
    let run = go_on(&module, &owner, "cite", &says).await;
    let ended = settle(&module.runner, &owner, &run, 60).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    let cited = Cited {
        harness: HARNESS,
        words,
        output,
        prompt,
        result: "ECHO_RECOVERED",
    };
    let reader = async |method: &'static str, params| module.call(&owner, method, params).await;
    check(reader, cited).await;
    module.stop().await;
}
