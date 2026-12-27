//! The plan's tool descriptions, in each request the agent sends.
//!
//! The agent has one budget of about 20,000 tokens for the tools it loads. It drops every
//! tool that doesn't fit, largest first, and says so nowhere: a chat with 45 tools lost
//! `bash`, `edit` and seven more. So the plan-tool server lists each tool without its
//! descriptions ([`brief`]), which leaves room for all of them, and the gateway puts the
//! descriptions back into the declarations of each request ([`describe`]). The model reads
//! what it would have read had the agent loaded the tools in full.

use serde_json::{json, Map, Value};
use std::borrow::Cow;

use crate::neutral::antigravity::{plan_tool_name, PLAN_TOOL_PREFIX};

const MAX_FUNCTION_NAME_BYTES: usize = 64;

pub(in crate::antigravity) fn model_name(name: &str) -> Cow<'_, str> {
    if name.len() + PLAN_TOOL_PREFIX.len() > MAX_FUNCTION_NAME_BYTES {
        Cow::Borrowed(name)
    } else {
        Cow::Owned(format!("{PLAN_TOOL_PREFIX}{name}"))
    }
}

fn unprefixed(name: &str) -> Option<&str> {
    plan_tool_name(name).filter(|_| name.len() > MAX_FUNCTION_NAME_BYTES)
}

fn provider_name(declaration: &mut Value) -> bool {
    let Some(name) = declaration["name"].as_str() else {
        return false;
    };
    let Some(bare) = unprefixed(name) else {
        return false;
    };
    declaration["name"] = Value::String(bare.to_owned());
    true
}

pub(super) fn provider_request(request: &Value) -> Cow<'_, Value> {
    fn children(value: &Value) -> &[Value] {
        value.as_array().map_or(&[], Vec::as_slice)
    }
    let declarations = children(&request["tools"])
        .iter()
        .flat_map(|group| children(&group["functionDeclarations"]));
    let history = children(&request["contents"])
        .iter()
        .flat_map(|content| children(&content["parts"]))
        .flat_map(|part| {
            [part.get("functionCall"), part.get("functionResponse")]
                .into_iter()
                .flatten()
        });
    if declarations
        .chain(history)
        .any(|tool| tool["name"].as_str().and_then(unprefixed).is_some())
    {
        let mut wire = request.clone();
        provider_names(&mut wire);
        Cow::Owned(wire)
    } else {
        Cow::Borrowed(request)
    }
}

/// Keep the agent's MCP prefix where Gemini has room for it. On longer names, drop it
/// consistently from the declarations and from both halves of each call in the history.
fn provider_names(request: &mut Value) -> bool {
    let mut changed = false;
    for group in request
        .get_mut("tools")
        .and_then(Value::as_array_mut)
        .into_iter()
        .flatten()
    {
        for declaration in group
            .get_mut("functionDeclarations")
            .and_then(Value::as_array_mut)
            .into_iter()
            .flatten()
        {
            changed |= provider_name(declaration);
        }
    }
    for content in request
        .get_mut("contents")
        .and_then(Value::as_array_mut)
        .into_iter()
        .flatten()
    {
        for part in content
            .get_mut("parts")
            .and_then(Value::as_array_mut)
            .into_iter()
            .flatten()
        {
            for kind in ["functionCall", "functionResponse"] {
                if let Some(function) = part.get_mut(kind) {
                    changed |= provider_name(function);
                }
            }
        }
    }
    changed
}

/// Translate long plan-tool names back to the agent's namespace before it records or runs
/// them. The agent's native tools are shorter than the names for which removing the prefix
/// is necessary, so the response needs no declaration lookup or per-request state.
pub(super) fn native_names(response: &mut Value) -> bool {
    let mut changed = false;
    for candidate in response
        .get_mut("candidates")
        .and_then(Value::as_array_mut)
        .into_iter()
        .flatten()
    {
        if let Some(parts) = candidate
            .pointer_mut("/content/parts")
            .and_then(Value::as_array_mut)
        {
            for part in parts {
                let Some(name) = part.pointer_mut("/functionCall/name") else {
                    continue;
                };
                if let Some(bare) = name.as_str().filter(|bare| {
                    !bare.starts_with(PLAN_TOOL_PREFIX)
                        && bare.len() <= MAX_FUNCTION_NAME_BYTES
                        && bare.len() + PLAN_TOOL_PREFIX.len() > MAX_FUNCTION_NAME_BYTES
                }) {
                    *name = Value::String(format!("{PLAN_TOOL_PREFIX}{bare}"));
                    changed = true;
                }
            }
        }
    }
    changed
}

/// Stands for the tool's description in the list the agent gets. The agent puts its own
/// words before it.
const PLACEHOLDER: &str = "(plan tool)";

/// `tool` as the plan-tool server lists it to the agent: without its description and
/// without those of its parameters, wherever [`describe`] puts them back.
pub fn brief(tool: &Value) -> Value {
    let mut tool = tool.clone();
    tool["description"] = json!(PLACEHOLDER);
    if let Some(schema) = tool.get_mut("input_schema") {
        strip(schema);
    }
    tool
}

fn strip(schema: &mut Value) {
    let Some(fields) = schema.as_object_mut() else {
        return;
    };
    if fields.get("description").is_some_and(Value::is_string) {
        fields.remove("description");
    }
    if let Some(properties) = fields.get_mut("properties").and_then(Value::as_object_mut) {
        properties.values_mut().for_each(strip);
    }
    if let Some(items) = fields.get_mut("items") {
        strip(items);
    }
    if let Some(choices) = fields.get_mut("anyOf").and_then(Value::as_array_mut) {
        choices.iter_mut().for_each(strip);
    }
}

/// Put the descriptions of `listed`, the tools the agent was given a [`brief`] list of,
/// into `body`'s tool declarations. Answers the listed tools `body` doesn't declare: the
/// model can't call those.
pub fn describe(body: &mut Value, listed: &[Value]) -> Vec<String> {
    let mut missing: Vec<&str> = listed
        .iter()
        .filter_map(|tool| tool["name"].as_str())
        .collect();
    let declarations = body
        .get_mut("tools")
        .and_then(Value::as_array_mut)
        .into_iter()
        .flatten()
        .filter_map(|group| group.get_mut("functionDeclarations")?.as_array_mut())
        .flatten();
    for declaration in declarations {
        let Some(name) = declaration["name"].as_str().and_then(plan_tool_name) else {
            continue;
        };
        let Some(tool) = listed.iter().find(|tool| tool["name"] == name) else {
            continue;
        };
        missing.retain(|other| *other != name);
        let full = tool["description"].as_str().unwrap_or_default();
        if let Some(text) = declaration["description"].as_str() {
            declaration["description"] = json!(text.replacen(PLACEHOLDER, full, 1));
        }
        if let Some(parameters) = declaration.get_mut("parameters") {
            restore(parameters, &tool["input_schema"]);
        }
    }
    missing.into_iter().map(str::to_owned).collect()
}

/// Put `schema`'s descriptions into `declared`, the agent's own form of the same schema.
/// A part the agent left out of its form gets none.
fn restore(declared: &mut Value, schema: &Value) {
    let Some(fields) = declared.as_object_mut() else {
        return;
    };
    if let Some(properties) = fields.get_mut("properties").and_then(Value::as_object_mut) {
        for (name, property) in properties {
            if let Some(schema) = schema["properties"].get(name) {
                restore(property, schema);
            }
        }
    }
    if let Some(items) = fields.get_mut("items") {
        restore(items, &schema["items"]);
    }
    if let Some(choices) = fields.get_mut("anyOf").and_then(Value::as_array_mut) {
        if let Some(schemas) = schema["anyOf"].as_array() {
            for (choice, schema) in choices.iter_mut().zip(schemas) {
                restore(choice, schema);
            }
        }
    }
    if let Some(text) = schema["description"].as_str() {
        if !fields.contains_key("description") {
            insert_sorted(fields, "description", json!(text));
        }
    }
}

/// Insert `key` where the agent, which sorts every schema's keys, would have put it.
fn insert_sorted(fields: &mut Map<String, Value>, key: &str, value: Value) {
    let mut value = Some(value);
    let mut sorted = Map::new();
    for (name, field) in std::mem::take(fields) {
        if name.as_str() > key {
            if let Some(value) = value.take() {
                sorted.insert(key.to_owned(), value);
            }
        }
        sorted.insert(name, field);
    }
    if let Some(value) = value {
        sorted.insert(key.to_owned(), value);
    }
    *fields = sorted;
}

#[cfg(test)]
mod tests {
    #[test]
    fn antigravity_tool_alias_prefix_round_trips_at_the_provider_length_limit() {
        use super::{native_names, provider_request, PLAN_TOOL_PREFIX};
        use serde_json::json;

        let alias = format!("{}_HuyCFG", "search".repeat(9));
        let native = format!("{PLAN_TOOL_PREFIX}{alias}");
        let fitting = format!(
            "{PLAN_TOOL_PREFIX}{}",
            "t".repeat(64 - PLAN_TOOL_PREFIX.len())
        );
        let native_request = json!({"tools":[{"functionDeclarations":[{"name":native},{"name":fitting}]}],
            "contents":[{"role":"model","parts":[{"functionCall":{"name":native,"args":{}}}]},
                {"role":"user","parts":[{"functionResponse":{"name":native,"response":{"ok":true}}}]}]});
        let request = provider_request(&native_request);
        assert_eq!(
            request["tools"][0]["functionDeclarations"][0]["name"],
            alias
        );
        assert_eq!(
            request["tools"][0]["functionDeclarations"][1]["name"],
            fitting
        );
        assert_eq!(
            request["contents"][0]["parts"][0]["functionCall"]["name"],
            alias
        );
        assert_eq!(
            request["contents"][1]["parts"][0]["functionResponse"]["name"],
            alias
        );
        assert!(matches!(
            provider_request(&request),
            std::borrow::Cow::Borrowed(_)
        ));
        assert_eq!(
            native_request["tools"][0]["functionDeclarations"][0]["name"],
            native
        );

        let mut response = json!({"candidates":[{"content":{"parts":[{"functionCall":{"name":alias,"args":{}}},
            {"functionCall":{"name":fitting,"args":{}}},{"functionCall":{"name":"manage_task","args":{}}}]}}]});
        assert!(native_names(&mut response));
        assert_eq!(
            response["candidates"][0]["content"]["parts"][0]["functionCall"]["name"],
            native
        );
        assert_eq!(
            response["candidates"][0]["content"]["parts"][1]["functionCall"]["name"],
            fitting
        );
        assert_eq!(
            response["candidates"][0]["content"]["parts"][2]["functionCall"]["name"],
            "manage_task"
        );
    }

    use super::*;

    fn tool() -> Value {
        json!({
            "name": "edit",
            "description": "Edit a file.",
            "reply": {"max_ms": 5},
            "input_schema": {
                "type": "object",
                "description": "All of it.",
                "properties": {
                    // A parameter may itself be named `description`.
                    "description": {"type": "string", "description": "What the edit does."},
                    "edits": {"type": "array", "description": "The edits.", "items": {
                        "type": "object",
                        "properties": {"line": {"type": "integer", "description": "From 1."}},
                    }},
                    "target": {"description": "Where.", "anyOf": [
                        {"type": "string", "description": "One path."},
                        {"type": "array", "items": {"type": "string"}},
                    ]},
                },
                "required": ["description"],
            },
        })
    }

    /// The declaration the agent makes of `tool`, as far as these tests need it.
    fn declared(tool: &Value) -> Value {
        json!({
            "description": format!("From the thalamus server.\n{}", tool["description"].as_str().unwrap()),
            "name": format!("mcp_thalamus_{}", tool["name"].as_str().unwrap()),
            "parameters": tool["input_schema"],
        })
    }

    #[test]
    fn a_brief_list_has_no_descriptions_and_a_request_gets_them_all_back() {
        let tool = tool();
        let brief = brief(&tool);
        assert_eq!(brief["reply"], tool["reply"]);
        assert_eq!(brief["input_schema"]["required"], json!(["description"]));
        assert_eq!(
            brief["input_schema"]["properties"]["description"],
            json!({"type": "string"})
        );
        for text in [
            "Edit a file",
            "All of it",
            "What the edit",
            "The edits",
            "From 1",
            "Where",
            "One path",
        ] {
            assert!(!brief.to_string().contains(text), "{text}: {brief}");
        }

        let own = json!({"name": "manage_task", "description": "The agent's own (plan tool)."});
        let mut body = json!({"tools": [{"functionDeclarations": [declared(&brief), own]}]});
        assert!(describe(&mut body, std::slice::from_ref(&tool)).is_empty());
        assert_eq!(
            body.to_string(),
            json!({"tools": [{"functionDeclarations": [declared(&tool), own]}]}).to_string()
        );
    }

    #[test]
    fn a_part_the_agent_left_out_gets_no_description() {
        let tool = tool();
        let mut declaration = declared(&brief(&tool));
        declaration["parameters"]["properties"]["edits"]["items"] = json!({});
        declaration["parameters"]["properties"]
            .as_object_mut()
            .unwrap()
            .remove("target");
        let mut body = json!({"tools": [{"functionDeclarations": [declaration]}]});
        assert!(describe(&mut body, std::slice::from_ref(&tool)).is_empty());
        let properties = &body["tools"][0]["functionDeclarations"][0]["parameters"]["properties"];
        assert_eq!(properties["edits"]["items"], json!({}));
        assert_eq!(properties["edits"]["description"], "The edits.");
        assert!(properties.get("target").is_none());
    }

    #[test]
    fn a_tool_the_agent_left_out_is_named() {
        let mut other = tool();
        other["name"] = json!("bash");
        let listed = [tool(), other];
        let mut body = json!({"tools": [{"functionDeclarations": [declared(&brief(&listed[0]))]}]});
        assert_eq!(describe(&mut body, &listed), ["bash"]);
        assert_eq!(describe(&mut json!({}), &listed), ["edit", "bash"]);
        assert!(describe(&mut body, &[]).is_empty());
    }
}
