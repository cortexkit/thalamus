//! Messages holding words the agent would take for its own commands, against the real agent:
//! each is a message like any other, to the model, to readers and to its sender.
use super::steers::{called, finished, hold_tools, items, receipt, steer};
use super::*;

const MARK: char = '\u{E000}';

/// `plan`, and Magic Context as its compaction provider when `managed`.
fn planned(module: &Module, rig: &Rig, managed: bool) -> Value {
    let mut plan = plan();
    if managed {
        let provider = Arc::new(crate::runner::test_providers::Mc::default());
        crate::runner::test_providers::attach_to_runner(&module.runner, &rig.store, &provider);
        plan["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    }
    plan
}

/// The words of every message a person sent, as the chat's display rows show them.
async fn shown(module: &Module, binding: &crate::runner::Binding) -> Vec<(Value, Value)> {
    let page = module
        .call(binding, "session.history", json!({"form": "display"}))
        .await;
    let rows = page["messages"].as_array().unwrap().iter();
    rows.map(|row| &row["row"])
        .filter(|row| row["role"] == "user")
        .map(|row| (row["text"].clone(), row["sender"].clone()))
        .collect()
}

/// Every message is answered, reaches the model once and as written, and stands in the
/// chat's history as written, with and without a compaction view. A later request repeats
/// the earlier messages byte for byte.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_takes_words_after_a_slash_as_a_message() {
    // What is sent, and what of it the agent puts in its requests: it drops characters that
    // show nothing, whoever wrote them.
    let same = |text: &'static str| (text, text);
    let sends = [
        same("/usage"),
        same("please open /learn page and say hi"),
        same("/plan x"),
        same("two lines\n/learn\n/plan more"),
        same("look at /Users/x/notes.txt, /etc/hosts and a/b"),
        same("(/plan) \"/learn\" `/usage` /nothing"),
        ("my \u{E000}/plan and \u{E000} mark", "my /plan and  mark"),
        ("pasted\u{200B} \u{1B}[1mbold\u{1B}[0m", "pasted [1mbold[0m"),
    ];
    for managed in [false, true] {
        let rig = Rig::new();
        let module = rig.start().await;
        let binding = rig.binding();
        let plan = planned(&module, &rig, managed);
        for (at, (text, _)) in sends.iter().enumerate() {
            let id = format!("slash-{at}");
            let run = module
                .start_run_planned(&binding, &id, text, plan.clone())
                .await;
            let status = settle(&module.runner, &binding, &run, 45).await;
            assert_eq!(status["state"], "completed", "{managed} {text:?}: {status}");
            let receipt = finished(&module, &binding, &id).await;
            assert_eq!(receipt["delivered"]["as"], "turn", "{text:?}: {receipt}");
        }
        let planners = planners_from(&rig, 0);
        assert_eq!(
            planners.len(),
            sends.len(),
            "one model step for each message"
        );
        for (at, planner) in planners.iter().enumerate() {
            let words: Vec<_> = items(planner)
                .into_iter()
                .filter(|item| item.starts_with("user: "))
                .collect();
            let written: Vec<_> = sends[..=at]
                .iter()
                .map(|(_, sent)| format!("user: {sent}"))
                .collect();
            assert_eq!(words, written, "managed={managed}");
            assert!(!planner["contents"].to_string().contains("[Slash Command]"));
        }
        for pair in planners.windows(2) {
            let [earlier, later] = pair else {
                unreachable!()
            };
            let earlier = earlier["contents"].as_array().unwrap();
            let later = later["contents"].as_array().unwrap();
            assert_eq!(later[..earlier.len()], earlier[..], "managed={managed}");
        }
        // Other requests, such as the one for a title, repeat a message bare.
        let own = sends.iter().position(|(text, _)| text.contains(MARK));
        for request in rig.requests() {
            let text = request["contents"].to_string();
            assert!(!text.contains(MARK) || own.is_some_and(|own| text.contains(sends[own].0)));
        }
        let owner = json!("prefrontal-core");
        let written: Vec<_> = sends
            .iter()
            .map(|(text, _)| (json!(text), owner.clone()))
            .collect();
        assert_eq!(shown(&module, &binding).await, written, "managed={managed}");
        let read = module
            .call(
                &binding,
                "session.read",
                json!({"from_ordinal": 1, "limit": 100}),
            )
            .await;
        let read: Vec<_> = read["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| &row["message"])
            .filter(|message| message["kind"] == "prompt")
            .map(|message| (message["parts"][0]["text"].clone(), owner.clone()))
            .collect();
        assert_eq!(read, written, "managed={managed}");
        module.stop().await;
    }
}

/// A message that goes in while the agent works: it joins the run after the tool call, as
/// written, and no command comes of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_takes_words_after_a_slash_while_it_works() {
    const STEER: &str = "then /learn from it, and /usage";
    for managed in [false, true] {
        let rig = Rig::new();
        let tools = hold_tools(&rig);
        let module = rig.start().await;
        let binding = rig.binding();
        let plan = planned(&module, &rig, managed);
        let run = module
            .start_run_planned(&binding, "start", steers::PROMPT, plan)
            .await;
        called(&rig, 1).await;
        steer(&module, &binding, "steer", STEER).await;
        tools.add_permits(1);
        let status = settle(&module.runner, &binding, &run, 45).await;
        assert_eq!(status["state"], "completed", "managed={managed}: {status}");
        let landed = receipt(&module, &binding, "steer").await;
        assert_eq!(landed["delivered"]["as"], "step", "{landed}");
        assert_eq!(landed["run_id"], run, "{landed}");
        let planners = planners_from(&rig, 0);
        assert_eq!(planners.len(), 2, "managed={managed}");
        assert_eq!(
            items(&planners[1]).last().unwrap(),
            &format!("user: {STEER}"),
            "managed={managed}"
        );
        assert!(!planners[1]["contents"]
            .to_string()
            .contains("[Slash Command]"));
        let owner = json!("prefrontal-core");
        assert_eq!(
            shown(&module, &binding).await,
            [
                (json!(steers::PROMPT), owner.clone()),
                (json!(STEER), owner)
            ],
            "managed={managed}"
        );
        module.stop().await;
    }
}
