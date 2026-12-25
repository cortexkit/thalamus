use super::*;
use crate::runner::test_providers::{attach_to_runner, Mc};

/// The tools Pi gets when it attaches, under a plan that names a guard of `bash` when `checked`.
async fn attached_tools(checked: bool) -> Value {
    let f = fixture();
    for (name, ms) in [("bash", 5_000), ("read", 6_000)] {
        let tool = ("aft".to_owned(), name.to_owned());
        let mut limits = f.provider.tool_reply_max_ms.lock().unwrap();
        limits.insert(tool, ms);
    }
    let mc = Arc::new(Mc::default());
    attach_to_runner(&runner(&f), &sqlite(&f), &mc);
    let mut plan = head_plan(false, false, false);
    if checked {
        let guard = json!([{"hook": "pre_tool", "phase": "validate", "ops": [],
            "tools": ["bash"], "on_unavailable": "refuse", "budget_ms": 20_000}]);
        *mc.declaration.lock().unwrap() = Some(json!({"subscriptions": guard}));
        plan["step_transform_items"] =
            json!([{"provider": "rules", "params": {}, "subscriptions": guard}]);
    }
    set_attach_plan(&f, plan);
    open(&f, "pi-one").await["tools"].take()
}

/// The extension ends a call at the tool's own limit, counted from its first request, so the
/// limit it gets has room for the plan's checks of that tool. Nothing else differs.
#[tokio::test]
async fn pi_waits_longer_for_a_checked_tool_only() {
    let plain = attached_tools(false).await;
    let mut checked = attached_tools(true).await;
    let bash = checked.as_array_mut().unwrap();
    let bash = bash.iter_mut().find(|tool| tool["name"] == "bash").unwrap();
    assert_eq!(bash["reply"]["max_ms"], 25_000, "{bash}");
    bash["reply"]["max_ms"] = json!(5_000);
    assert_eq!(checked, plain);
}
