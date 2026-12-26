//! What the person or module that started a session allows its model (llm-runner contract
//! 9.3.1), in each request the agent sends: a session started without tools is offered none,
//! and a reply is no longer than asked for. A run's temperature goes in here too.

use serde_json::Value;

use crate::neutral::antigravity::plan_tool_name;

const LIMIT: &str = "maxOutputTokens";

/// The tools of its own that the agent declares in every request, whatever it is told. Its
/// hook answers each call to one of them (`antigravity::hook`).
pub(in crate::antigravity) const OWN_TOOLS: [&str; 3] =
    ["manage_task", "list_resources", "read_resource"];

/// Take every tool out of `body` but the plan tools `names`.
pub(super) fn keep_only_tools(body: &mut Value, names: &[String]) {
    keep_tools(body, |name| {
        plan_tool_name(name).is_some_and(|name| names.iter().any(|offered| offered == name))
    });
}

/// Take every tool out of `body` that is neither a plan tool nor one of [`OWN_TOOLS`], and name
/// what was taken out. A newer agent can bring a tool that nothing here would stop: no plan
/// offers it, the hook isn't asked about it, and the agent needn't ask before it runs it.
pub(super) fn drop_unknown_tools(body: &mut Value) -> Vec<String> {
    keep_tools(body, |name| {
        plan_tool_name(name).is_some() || OWN_TOOLS.contains(&name)
    })
}

/// Take the tools out of `body` whose name `keep` turns down, and name them. A request left
/// without tools has no `tools` at all, and nothing that says how to call them.
fn keep_tools(body: &mut Value, keep: impl Fn(&str) -> bool) -> Vec<String> {
    let mut dropped = Vec::new();
    let Some(body) = body.as_object_mut() else {
        return dropped;
    };
    let mut left = false;
    if let Some(groups) = body.get_mut("tools").and_then(Value::as_array_mut) {
        groups.retain_mut(|group| {
            let Some(tools) = group
                .get_mut("functionDeclarations")
                .and_then(Value::as_array_mut)
            else {
                // A tool that runs at the provider, such as `googleSearch`.
                let named = group.as_object().into_iter().flat_map(|group| group.keys());
                dropped.extend(named.cloned());
                return false;
            };
            tools.retain(|tool| {
                let name = tool["name"].as_str().unwrap_or_default();
                let kept = keep(name);
                if !kept {
                    dropped.push(name.to_owned());
                }
                kept
            });
            !tools.is_empty()
        });
        left = !groups.is_empty();
    }
    if !left {
        body.remove("tools");
        body.remove("toolConfig");
    }
    dropped
}

/// The output limit that goes in place of `written`, the one a request names: `limit`, when
/// that is lower. The rule for a chat's own requests and for the side questions about it.
pub(super) fn lower(written: u64, limit: u64) -> Option<u64> {
    (limit < written).then_some(limit)
}

/// The output limit `body` has to go out with so that its reply is no longer than `limit`.
/// `None` when it names a limit that low already. A request that names none gets `limit`.
pub(super) fn lowered(body: &Value, limit: u64) -> Option<u64> {
    body["generationConfig"][LIMIT]
        .as_u64()
        .map_or(Some(limit), |written| lower(written, limit))
}

pub(super) fn set_output_limit(body: &mut Value, limit: u64) {
    body["generationConfig"][LIMIT] = limit.into();
}

/// Whether `body` lets its model think before it answers.
pub(super) fn thinks(body: &Value) -> bool {
    let thinking = &body["generationConfig"]["thinkingConfig"];
    thinking.is_object() && thinking["thinkingBudget"] != 0
}

pub(super) fn set_temperature(body: &mut Value, temperature: f64) {
    body["generationConfig"]["temperature"] = temperature.into();
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_request_keeps_only_the_tools_it_may_offer() {
        let request = || {
            json!({
                "contents": [{"role": "user", "parts": [{"text": "hi"}]}],
                "tools": [
                    {"functionDeclarations": [{"name": "manage_task"}, {"name": "read_resource"}]},
                    {"functionDeclarations": [{"name": "submit_result"},
                        {"name": "mcp_thalamus_echo"}, {"name": "mcp_thalamus_submit_result"}]},
                    {"googleSearch": {}},
                ],
                "toolConfig": {"functionCallingConfig": {"mode": "VALIDATED"}},
            })
        };
        let mut none = request();
        keep_only_tools(&mut none, &[]);
        assert_eq!(none, json!({"contents": request()["contents"]}));

        let mut submit = request();
        keep_only_tools(&mut submit, &["submit_result".into()]);
        assert_eq!(
            submit["tools"],
            json!([{"functionDeclarations": [{"name": "mcp_thalamus_submit_result"}]}])
        );
        assert_eq!(submit["toolConfig"], request()["toolConfig"]);
    }

    #[test]
    fn a_tool_that_a_newer_agent_brings_is_not_offered() {
        let own: Vec<Value> = OWN_TOOLS.iter().map(|name| json!({"name": name})).collect();
        let plan = json!({"functionDeclarations": [{"name": "mcp_thalamus_echo"}]});
        let known = json!({"tools": [{"functionDeclarations": own}, plan], "toolConfig": {}});
        let mut body = known.clone();
        assert_eq!(drop_unknown_tools(&mut body), Vec::<String>::new());
        assert_eq!(body, known);

        let tools = body["tools"].as_array_mut().unwrap();
        tools[0]["functionDeclarations"]
            .as_array_mut()
            .unwrap()
            .insert(1, json!({"name": "run_command"}));
        tools.push(json!({"googleSearch": {}}));
        assert_eq!(
            drop_unknown_tools(&mut body),
            ["run_command", "googleSearch"]
        );
        assert_eq!(body, known);
    }

    #[test]
    fn only_a_request_with_room_to_think_thinks() {
        for (config, expected) in [
            (json!({}), false),
            (json!({"thinkingConfig": {"thinkingBudget": 0}}), false),
            (json!({"thinkingConfig": {"thinkingBudget": 1024}}), true),
            (json!({"thinkingConfig": {"thinkingLevel": "HIGH"}}), true),
        ] {
            let body = json!({ "generationConfig": config });
            assert_eq!(thinks(&body), expected, "{body}");
        }
    }

    #[test]
    fn the_lowest_output_limit_holds() {
        for (written, limit, sent) in [
            (json!({"maxOutputTokens": 64_000}), 300, Some(300)),
            (json!({"maxOutputTokens": 300}), 300, None),
            (json!({"maxOutputTokens": 300}), 64_000, None),
            (json!({"temperature": 1}), 300, Some(300)),
            (Value::Null, 300, Some(300)),
        ] {
            let mut body = json!({"contents": [], "generationConfig": written});
            assert_eq!(lowered(&body, limit), sent, "{body} {limit}");
            if let Some(sent) = sent {
                let others = body["generationConfig"].clone();
                set_output_limit(&mut body, sent);
                assert_eq!(body["generationConfig"]["maxOutputTokens"], sent);
                assert_eq!(
                    body["generationConfig"]["temperature"],
                    others["temperature"]
                );
            }
        }
    }
}
