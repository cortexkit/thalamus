use crate::settings::personal::Guidance;
use serde_json::{json, Value};

const AFT: &str = "aft";
pub(super) const MAGIC_CONTEXT: &str = "magic-context";
const HEAD: &str = "head";
const WORKER: &str = "worker";

// Item order also decides tool-name collisions and the order of the app's guidance.
type PlanItems = fn(bool, bool) -> Value;
const PROVIDERS: &[(&str, PlanItems)] = &[
    (AFT, |_, _| {
        json!({
            "tools": {"provider": AFT, "preset": HEAD, "optional": true},
            "text": {"provider": AFT, "preset": HEAD, "optional": true},
        })
    }),
    (MAGIC_CONTEXT, |persistent, has_parent| {
        let preset = if has_parent { WORKER } else { HEAD };
        json!({
            "tools": {"provider": MAGIC_CONTEXT, "preset": preset, "params": {"compacting": persistent}, "optional": true},
            "text": {"provider": MAGIC_CONTEXT, "preset": preset, "params": {"compacting": persistent}, "optional": true},
            "compaction": {"provider": MAGIC_CONTEXT, "preset": preset, "params": {}},
            "transform": {"provider": MAGIC_CONTEXT, "preset": HEAD, "params": {}, "subscriptions": [
                {"hook": "pre_user", "ops": ["append"], "budget_ms": 1500, "on_unavailable": "pass"}
            ]},
        })
    }),
];

/// What a person knows a provider as.
pub(super) fn name(provider: &str) -> &str {
    match provider {
        AFT => "Agent Foundational Toolkit",
        MAGIC_CONTEXT => "Context and Memory Manager",
        other => other,
    }
}

pub(super) fn order() -> Vec<String> {
    PROVIDERS.iter().map(|(id, _)| (*id).into()).collect()
}

pub(super) fn items(
    installed: &[String],
    guidance: &Guidance,
    persistent: bool,
    has_parent: bool,
) -> Value {
    let mut tools = Vec::new();
    let mut text = Vec::new();
    let mut compaction = None;
    let mut transforms = Vec::new();
    for (provider, definitions) in PROVIDERS {
        if !installed.iter().any(|id| id == provider) {
            continue;
        }
        let mut definitions = definitions(persistent, has_parent);
        tools.push(definitions["tools"].take());
        if *provider != MAGIC_CONTEXT || guidance.on {
            text.push(definitions["text"].take());
        }
        if let Some(item) = definitions.get_mut("compaction").filter(|_| persistent) {
            compaction = Some(item.take());
        }
        if let Some(item) = definitions.get_mut("transform").filter(|_| !has_parent) {
            transforms.push(item.take());
        }
    }
    let mut plan =
        json!({"tool_items":tools,"system_text_items":text,"step_transform_items":transforms});
    if let Some(compaction) = compaction {
        plan["compaction_item"] = compaction;
    }
    plan
}

#[cfg(test)]
use crate::settings::personal::Choices;

#[test]
fn magic_context_guidance_is_independent_of_its_tools_and_code_tools_guidance() {
    let mut setting = Choices::default().guidance("profile", None);
    let enabled = items(&order(), &setting, true, false);
    assert_eq!(enabled["system_text_items"][0]["provider"], AFT);
    assert_eq!(enabled["system_text_items"][1]["provider"], MAGIC_CONTEXT);
    setting.on = false;
    let disabled = items(&order(), &setting, true, false);
    assert_eq!(
        disabled["system_text_items"],
        json!([enabled["system_text_items"][0]])
    );
    for field in ["tool_items", "compaction_item", "step_transform_items"] {
        assert_eq!(disabled[field], enabled[field]);
    }
}

#[test]
fn personal_plan_chooses_preset_and_compaction_independently() {
    let setting = Choices::default().guidance("profile", None);
    let head = items(&order(), &setting, true, false);
    for (has_parent, persistent, expected) in [
        (false, true, "head"),
        (false, false, "head"),
        (true, true, "worker"),
        (true, false, "worker"),
    ] {
        let plan = items(&order(), &setting, persistent, has_parent);
        for field in ["tool_items", "system_text_items"] {
            assert_eq!(plan[field][0], head[field][0]);
            assert_eq!(plan[field][1]["preset"], expected);
            assert_eq!(plan[field][1]["params"]["compacting"], persistent);
        }
        if persistent {
            assert_eq!(plan["compaction_item"]["preset"], expected);
        } else {
            assert!(plan.get("compaction_item").is_none());
        }
        assert_eq!(
            plan["step_transform_items"].as_array().unwrap().len(),
            usize::from(!has_parent)
        );
    }
}
