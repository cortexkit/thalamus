//! The plan's tool descriptions, in each request the agent sends.
//!
//! The agent has one budget of about 20,000 tokens for the tools it loads. It drops every
//! tool that doesn't fit, largest first, and says so nowhere: a chat with 45 tools lost
//! `bash`, `edit` and seven more. So the plan-tool server lists each tool without its
//! descriptions ([`brief`]), which leaves room for all of them, and the gateway puts the
//! descriptions back into the declarations of each request ([`describe`]). The model reads
//! what it would have read had the agent loaded the tools in full.

use serde_json::{json, Map, Value};

use crate::neutral::antigravity::plan_tool_name;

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
