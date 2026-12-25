//! The `post_tool` hooks of a plan's tool results on a real host: a secret lies across the
//! place where the runner cuts the result, and the plan's provider hides it. Each host's own
//! test starts its host and hands the chat over; what must hold is the same for all four.
use crate::pi_head::open::tests::{call_as, run_end, went_out};
use crate::runner::test_providers::{attach_to_runner, Mc};
use crate::runner::tests_pre_tool_real::Chat;
use serde_json::{json, Value};
use std::sync::Arc;

const SECRET: &str = "no-Q7vWz2LrT9xKc4NmB8yHd3FgJ6pRs5aUeXo1ViGwDtMhZqCnYbKf";

/// One line of 60,000 bytes. The secret stands without a gap around the places where a result
/// is cut: at 51,200 bytes, and on Antigravity a little before 10,240, where its own limit
/// leaves room for the runner's note.
fn answer() -> String {
    let mut text = String::new();
    for (from, to) in [(9_900, 10_300), (51_000, 51_300)] {
        text.push_str(&"x".repeat(from - text.len()));
        while text.len() < to {
            text.push_str(SECRET);
        }
    }
    text.push_str(&"y".repeat(60_000 - text.len()));
    text
}

fn shows_a_piece(text: &str) -> bool {
    let mut pieces = SECRET.as_bytes().windows(12);
    pieces.any(|piece| text.contains(std::str::from_utf8(piece).unwrap()))
}

pub(crate) async fn a_secret_across_the_cut_is_hidden(mut chat: Chat<'_>) {
    let mc = Arc::new(Mc::default());
    attach_to_runner(chat.runner, chat.store, &mc);
    let (module, name, _) = chat.tool;
    let whole = answer();
    chat.provider.tool_replies.lock().unwrap().insert(
        (module.into(), name.into()),
        json!({"content": [{"type": "text", "text": whole}],
            "structuredContent": {"copy": whole}}),
    );
    let mut plan = chat.plan.take();
    let hooks = json!([{"hook": "post_tool", "tools": [name], "ops": ["replace"],
        "on_unavailable": "refuse", "budget_ms": 5000}]);
    *mc.declaration.lock().unwrap() = Some(json!({"subscriptions": hooks}));
    plan["step_transform_items"] =
        json!([{"provider": "vault", "params": {}, "subscriptions": hooks}]);
    plan["user_grants"] = json!([{"module": "vault", "hook": "post_tool", "tools": [name]}]);
    *mc.result_hook.lock().unwrap() = Some(Arc::new(|request: &Value| {
        let text = request["blocks"][0].as_str()?;
        Some(
            json!({"answer": "ops", "ops": [{"op": "replace", "block": 0,
            "value": text.replace(SECRET, "[hidden]")}]}),
        )
    }));
    let read = async |method: &str, params: Value| {
        call_as(chat.runner, chat.owner, method, params)
            .await
            .unwrap_or_else(|refusal| panic!("{method} refused: {refusal:?}"))
    };
    let run = async |id: &str, plan: Option<&Value>| {
        let mut send = json!({"prompt": chat.prompt, "send_id": id, "model": chat.model});
        if let Some(plan) = plan {
            send["plan"] = plan.clone();
        }
        let sent = went_out(chat.runner, chat.owner, &send).await;
        let status = run_end(chat.runner, chat.owner, &sent["run_id"]).await;
        assert_eq!(status["state"], "completed", "{id}: {status}");
        let calls = read("run.tool_calls", json!({"run_id": sent["run_id"]})).await;
        assert_eq!(calls["calls"].as_array().unwrap().len(), 1, "{id}: {calls}");
        calls["calls"][0].clone()
    };

    let call = run("hidden", Some(&plan)).await;
    assert_eq!(call["outcome"], "succeeded", "{call}");
    assert_eq!(call["dispatched_to"], module, "{call}");
    let asked = mc.calls_to("transform.hook");
    assert_eq!(asked.len(), 1);
    assert_eq!(asked[0]["params"]["blocks"], json!([whole]));
    assert_eq!(asked[0]["params"]["tool"], name);
    let requests = json!((chat.requests)()).to_string();
    assert!(
        requests.contains("[hidden]"),
        "the model never got the result"
    );
    assert!(requests.contains("[The runner cut this result: "));
    assert!(!shows_a_piece(&requests), "the model got a piece of it");

    // A provider that is away withholds the next result.
    *mc.result_hook.lock().unwrap() = None;
    let call = run("withheld", None).await;
    assert_eq!(call["outcome"], "failed", "{call}");
    let requests = json!((chat.requests)()).to_string();
    assert!(requests.contains(
        "post_tool_unavailable: vault; the tool was executed, and its result was withheld"
    ));
    assert!(!shows_a_piece(&requests), "the model got a piece of it");

    let page = json!({"from_ordinal": 1, "limit": 100, "include_display_facts": true});
    for (method, params) in [
        ("session.read", page),
        ("session.history", json!({})),
        ("session.history", json!({"form": "display"})),
    ] {
        let page = read(method, params).await.to_string();
        assert!(page.contains("[hidden]"), "{method}");
        assert!(!shows_a_piece(&page), "{method} shows a piece of it");
    }
    let mut live = chat
        .runner
        .subscribe(chat.owner, &json!({"from": "start"}))
        .await
        .unwrap_or_else(|refusal| panic!("session.subscribe refused: {refusal:?}"));
    loop {
        let frames = chat.runner.poll(&mut live).unwrap();
        if frames.is_empty() {
            break;
        }
        assert!(
            !shows_a_piece(&json!(frames).to_string()),
            "an event shows it"
        );
    }
    let held = thalamus_harness_runner::test_seams::holds_a_piece(chat.store, SECRET);
    assert_eq!(held, None, "the store holds a piece of it");
    let describe = read("role.describe", json!({})).await;
    let offered = describe["step_hooks"].as_array().unwrap();
    assert!(offered.contains(&json!("post_tool")), "{describe}");
}
