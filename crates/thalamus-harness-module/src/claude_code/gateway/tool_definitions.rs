//! Render definitions from the applied plan without changing Claude Code's tool
//! membership or the bytes of definitions that already match. Claude Code keeps a
//! retained tool's saved definition even after a relist or a `--resume` launch.
use super::scan::{self, Edits, Malformed, Span};
use serde_json::Value;
use std::collections::BTreeMap;

fn walk(Malformed(at): Malformed) -> String {
    format!("the request's tool definitions could not be walked at byte {at}")
}

/// Replace only the description and schema of offered plan tools. A removed tool can
/// remain in Claude Code's list; it keeps its old bytes here and is refused if called.
/// A deferred addition that is only a reference resolves through the top-level list;
/// one carrying a full definition is rendered here too.
pub(crate) fn render(body: &[u8], definitions: &[Value]) -> Result<Vec<u8>, String> {
    let definitions: BTreeMap<String, Value> = definitions
        .iter()
        .filter_map(crate::claude_code::mcp::listed)
        .filter_map(|tool| Some((tool["name"].as_str()?.to_owned(), tool)))
        .collect();
    if definitions.is_empty() {
        return Ok(body.to_vec());
    }
    let top = scan::object(body, &scan::root(body).map_err(walk)?).map_err(walk)?;
    let mut edits = Edits::default();
    if let Some(tools) = scan::member(&top, "tools").filter(|m| scan::is_array(body, &m.value)) {
        for tool in scan::array(body, &tools.value).map_err(walk)? {
            definition(body, &tool, &definitions, &mut edits)?;
        }
    }
    if let Some(messages) =
        scan::member(&top, "messages").filter(|m| scan::is_array(body, &m.value))
    {
        for message in scan::array(body, &messages.value).map_err(walk)? {
            if !scan::is_object(body, &message) {
                continue;
            }
            let message = scan::object(body, &message).map_err(walk)?;
            let Some(content) =
                scan::member(&message, "content").filter(|m| scan::is_array(body, &m.value))
            else {
                continue;
            };
            for block in scan::array(body, &content.value).map_err(walk)? {
                if !scan::is_object(body, &block) {
                    continue;
                }
                let block = scan::object(body, &block).map_err(walk)?;
                if scan::member(&block, "type")
                    .and_then(|m| scan::string(body, &m.value))
                    .as_deref()
                    != Some("tool_addition")
                {
                    continue;
                }
                if let Some(tool) = scan::member(&block, "tool") {
                    definition(body, &tool.value, &definitions, &mut edits)?;
                }
            }
        }
    }
    edits.apply(body).map_err(walk)
}

fn definition(
    body: &[u8],
    span: &Span,
    definitions: &BTreeMap<String, Value>,
    edits: &mut Edits,
) -> Result<(), String> {
    if !scan::is_object(body, span) {
        return Ok(());
    }
    let fields = scan::object(body, span).map_err(walk)?;
    if scan::member(&fields, "type")
        .and_then(|m| scan::string(body, &m.value))
        .as_deref()
        == Some("tool_reference")
    {
        return Ok(());
    }
    let Some(name) = scan::member(&fields, "name").and_then(|m| scan::string(body, &m.value))
    else {
        return Ok(());
    };
    let name = crate::claude_code::tool_names::model_name(&name).unwrap_or(&name);
    let Some(tool) = definitions.get(name) else {
        return Ok(());
    };
    let mut missing = Vec::new();
    for (field, value) in [
        ("description", &tool["description"]),
        ("input_schema", &tool["inputSchema"]),
    ] {
        match scan::member(&fields, field) {
            Some(member) => {
                let current: Value = serde_json::from_slice(&body[member.value.clone()])
                    .map_err(|error| error.to_string())?;
                let canonical = cortexkit_role_tool_provider::catalog::composition_digest;
                if canonical(&current).ok() != canonical(value).ok() {
                    edits.replace(
                        member.value.clone(),
                        serde_json::to_vec(value).map_err(|error| error.to_string())?,
                    );
                }
            }
            None => missing.push(format!("\"{field}\":{value}")),
        }
    }
    if !missing.is_empty() {
        let separator = if fields.is_empty() { "" } else { "," };
        edits.replace(
            span.end - 1..span.end - 1,
            format!("{separator}{}", missing.join(",")).into_bytes(),
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn plan() -> Vec<Value> {
        vec![json!({"name": "echo", "description": "New echo.",
            "input_schema": {"type": "object", "properties": {"revision": {"type": "string"}},
                "required": ["revision"], "maxProperties": 1}})]
    }

    #[test]
    fn matching_definitions_leave_every_request_byte_unchanged() {
        let body = br#"{ "tools" : [{"input_schema": {"maxProperties":1.0,"required":["revision"],"properties":{"revision":{"type":"string"}},"type":"object"}, "name":"echo", "description":"New \u0065cho.", "defer_loading":true,"cache_control":{"type":"ephemeral"}}],"messages": [] }"#;
        assert_eq!(render(body, &plan()).unwrap(), body);
    }

    #[test]
    fn the_applied_definitions_replace_only_their_value_spans() {
        let body = br#"{ "tools" : [{"name":"echo", "description" : "Old echo.", "input_schema" : {"type":"object"}, "defer_loading":true,"cache_control":{"type":"ephemeral"}},{"name":"removed","description":"Keep these bytes.","input_schema":{}}],"messages": [] }"#;
        let expected = String::from_utf8(body.to_vec())
            .unwrap()
            .replace("\"Old echo.\"", "\"New echo.\"")
            .replace(
                "{\"type\":\"object\"}",
                &plan()[0]["input_schema"].to_string(),
            );
        assert_eq!(render(body, &plan()).unwrap(), expected.as_bytes());
    }

    #[test]
    fn deferred_full_definitions_change_and_references_keep_their_shape() {
        let body = json!({"tools": [{"name": "echo", "description": "Old echo.", "input_schema": {}}],
            "messages": [{"role": "system", "content": [
                {"type": "tool_addition", "tool": {"name": "echo", "description": "Old echo.", "input_schema": {}, "defer_loading": true}},
                {"type": "tool_addition", "tool": {"name": "echo", "type": "tool_reference"}},
                {"type": "text", "text": "Old echo."}]}]});
        let rendered: Value =
            serde_json::from_slice(&render(&serde_json::to_vec(&body).unwrap(), &plan()).unwrap())
                .unwrap();
        let full = &rendered["messages"][0]["content"][0]["tool"];
        assert_eq!(full["description"], "New echo.");
        assert_eq!(full["input_schema"], plan()[0]["input_schema"]);
        assert_eq!(full["defer_loading"], true);
        assert_eq!(
            rendered["messages"][0]["content"].as_array().unwrap()[1..],
            body["messages"][0]["content"].as_array().unwrap()[1..]
        );
    }

    #[test]
    fn missing_definition_fields_are_filled_without_changing_membership() {
        let body = br#"{"tools":[{"name":"echo"},{"name":"unknown"}],"messages":[]}"#;
        let rendered: Value = serde_json::from_slice(&render(body, &plan()).unwrap()).unwrap();
        assert_eq!(rendered["tools"][0]["description"], "New echo.");
        assert_eq!(
            rendered["tools"][0]["input_schema"],
            plan()[0]["input_schema"]
        );
        assert_eq!(rendered["tools"][1], json!({"name": "unknown"}));
        assert_eq!(rendered["tools"].as_array().unwrap().len(), 2);
    }
}
