//! Render the request's plan tools from the applied plan: each offered plan tool's
//! description and schema, and which plan tools the request offers, in which order.
//! A running Claude Code keeps listing a tool a plan change removed, keeps a retained
//! tool's saved definition even after a relist or a `--resume` launch, and lists a tool a
//! change added after the ones it already had. A relaunched one lists exactly the plan's
//! tools, in the plan's order. Rendering every request the relaunched way keeps the
//! `tools` array the same across a relaunch, so a module restart doesn't rewrite the
//! prompt cache from the first byte.
use super::scan::{self, Edits, Malformed, Span};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

fn walk(Malformed(at): Malformed) -> String {
    format!("the request's tool definitions could not be walked at byte {at}")
}

/// The plan tools Claude Code offers in `sent`, the request as it sent it, by the names
/// the model sees.
pub(crate) fn offered_plan_names(sent: &Value) -> BTreeSet<String> {
    sent["tools"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|tool| tool["name"].as_str())
        .filter_map(crate::claude_code::tool_names::model_name)
        .map(str::to_owned)
        .collect()
}

/// Render `body`'s plan tools from `definitions`, the applied plan's tools. `offered` names
/// the plan tools Claude Code offered ([`offered_plan_names`]); a tool outside it, such as
/// the tool search tool, is left as it is.
/// - Each plan tool's description and schema become the plan's, changing only those value
///   spans, and only where they differ. A deferred addition that is only a reference
///   resolves through the top-level list; one carrying a full definition is rendered too.
/// - An offered plan tool the plan no longer has is taken out, unless a reference in the
///   history names it: the provider refuses a `tool_reference` whose tool isn't offered,
///   but takes a `tool_use` of one that isn't. A later call of it is refused by the tool
///   lane.
/// - The plan tools stand in the plan's order, by name, in the places plan tools hold.
pub(crate) fn render(
    body: &[u8],
    definitions: &[Value],
    offered: &BTreeSet<String>,
) -> Result<Vec<u8>, String> {
    let definitions: BTreeMap<String, Value> = definitions
        .iter()
        .filter_map(crate::claude_code::mcp::listed)
        .filter_map(|tool| Some((tool["name"].as_str()?.to_owned(), tool)))
        .collect();
    if definitions.is_empty() {
        return Ok(body.to_vec());
    }
    let body = definitions_rendered(body, &definitions)?;
    membership(&body, &definitions, offered)
}

fn definitions_rendered(
    body: &[u8],
    definitions: &BTreeMap<String, Value>,
) -> Result<Vec<u8>, String> {
    let top = scan::object(body, &scan::root(body).map_err(walk)?).map_err(walk)?;
    let mut edits = Edits::default();
    if let Some(tools) = scan::member(&top, "tools").filter(|m| scan::is_array(body, &m.value)) {
        for tool in scan::array(body, &tools.value).map_err(walk)? {
            definition(body, &tool, definitions, &mut edits)?;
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
                    definition(body, &tool.value, definitions, &mut edits)?;
                }
            }
        }
    }
    edits.apply(body).map_err(walk)
}

/// The name the model sees for the tool at `span`, if it is a named tool.
fn tool_name(body: &[u8], span: &Span) -> Result<Option<String>, String> {
    if !scan::is_object(body, span) {
        return Ok(None);
    }
    let fields = scan::object(body, span).map_err(walk)?;
    Ok(scan::member(&fields, "name")
        .and_then(|m| scan::string(body, &m.value))
        .map(|name| {
            crate::claude_code::tool_names::model_name(&name)
                .unwrap_or(&name)
                .to_owned()
        }))
}

/// The tools the request's history names by reference (`tool_reference`), by the names
/// the model sees. The provider refuses a request whose reference names no offered tool.
fn referenced(body: &[u8]) -> Result<BTreeSet<String>, String> {
    fn collect(value: &Value, names: &mut BTreeSet<String>) {
        match value {
            Value::Object(fields) => {
                if fields.get("type").and_then(Value::as_str) == Some("tool_reference") {
                    for key in ["name", "tool_name"] {
                        if let Some(name) = fields.get(key).and_then(Value::as_str) {
                            let name =
                                crate::claude_code::tool_names::model_name(name).unwrap_or(name);
                            names.insert(name.to_owned());
                        }
                    }
                }
                fields.values().for_each(|value| collect(value, names));
            }
            Value::Array(items) => items.iter().for_each(|value| collect(value, names)),
            _ => {}
        }
    }
    let mut names = BTreeSet::new();
    // Bodies without the literal `"tool_reference"` marker skip full JSON parsing.
    if body.windows(16).any(|w| w == b"\"tool_reference\"") {
        let messages: Value = serde_json::from_slice::<Value>(body)
            .map_err(|error| error.to_string())?["messages"]
            .take();
        collect(&messages, &mut names);
    }
    Ok(names)
}

/// Offer the plan's tools in name order. An offered tool removed from the plan stays, in
/// name order among them, when a historical `tool_reference` names it, so the provider can
/// accept that history; the tool lane still refuses later calls. Move whole tool entries and
/// leave every other byte as it is.
fn membership(
    body: &[u8],
    definitions: &BTreeMap<String, Value>,
    offered: &BTreeSet<String>,
) -> Result<Vec<u8>, String> {
    let top = scan::object(body, &scan::root(body).map_err(walk)?).map_err(walk)?;
    let Some(tools) = scan::member(&top, "tools").filter(|m| scan::is_array(body, &m.value)) else {
        return Ok(body.to_vec());
    };
    let items = scan::array(body, &tools.value).map_err(walk)?;
    let mut planned = Vec::new();
    let mut stale = Vec::new();
    for (index, item) in items.iter().enumerate() {
        match tool_name(body, item)? {
            Some(name) if definitions.contains_key(&name) => planned.push((index, name)),
            Some(name) if offered.contains(&name) => stale.push((index, name)),
            _ => {}
        }
    }
    let referenced = if stale.is_empty() {
        BTreeSet::new()
    } else {
        referenced(body)?
    };
    // A stale tool a reference names stays, among the plan's tools in name order.
    let (kept, removed): (Vec<_>, Vec<_>) = stale
        .into_iter()
        .partition(|(_, name)| referenced.contains(name));
    planned.extend(kept);
    planned.sort_by_key(|(index, _)| *index);
    let mut ordered = planned.clone();
    ordered.sort_by(|(_, a), (_, b)| a.cmp(b));
    if removed.is_empty() && planned == ordered {
        return Ok(body.to_vec());
    }
    let mut edits = Edits::default();
    for ((slot, _), (from, _)) in planned.iter().zip(&ordered) {
        if slot != from {
            edits.replace(items[*slot].clone(), body[items[*from].clone()].to_vec());
        }
    }
    let removed: Vec<usize> = removed.into_iter().map(|(index, _)| index).collect();
    for span in scan::removals(&items, &removed) {
        edits.remove(span);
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
        assert_eq!(render(body, &plan(), &BTreeSet::new()).unwrap(), body);
    }

    #[test]
    fn object_without_properties_keeps_the_no_argument_request_bytes() {
        let body = br#"{ "tools" : [{"name":"echo","description":"Read status.","input_schema":{"type":"object", "properties": {}, "additionalProperties": false}}], "messages": [] }"#;
        let plan = [
            json!({"name": "echo", "description": "Read status.", "schema_digest": "a".repeat(64),
            "input_schema": {"type": "object", "additionalProperties": false}}),
        ];
        assert_eq!(render(body, &plan, &BTreeSet::new()).unwrap(), body);
    }

    #[test]
    fn an_unpinned_submit_result_keeps_the_callers_no_properties_request_bytes() {
        let body = br#"{ "tools" : [{"name":"submit_result","description":"Submit.","input_schema":{ "type": "object" }}], "messages": [] }"#;
        let plan = [json!({"name": "submit_result", "description": "Submit.",
            "input_schema": {"type": "object"}})];
        assert_eq!(render(body, &plan, &BTreeSet::new()).unwrap(), body);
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
        assert_eq!(
            render(body, &plan(), &BTreeSet::new()).unwrap(),
            expected.as_bytes()
        );
    }

    #[test]
    fn deferred_full_definitions_change_and_references_keep_their_shape() {
        let body = json!({"tools": [{"name": "echo", "description": "Old echo.", "input_schema": {}}],
            "messages": [{"role": "system", "content": [
                {"type": "tool_addition", "tool": {"name": "echo", "description": "Old echo.", "input_schema": {}, "defer_loading": true}},
                {"type": "tool_addition", "tool": {"name": "echo", "type": "tool_reference"}},
                {"type": "text", "text": "Old echo."}]}]});
        let rendered: Value = serde_json::from_slice(
            &render(
                &serde_json::to_vec(&body).unwrap(),
                &plan(),
                &BTreeSet::new(),
            )
            .unwrap(),
        )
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
        let rendered: Value =
            serde_json::from_slice(&render(body, &plan(), &BTreeSet::new()).unwrap()).unwrap();
        assert_eq!(rendered["tools"][0]["description"], "New echo.");
        assert_eq!(
            rendered["tools"][0]["input_schema"],
            plan()[0]["input_schema"]
        );
        assert_eq!(rendered["tools"][1], json!({"name": "unknown"}));
        assert_eq!(rendered["tools"].as_array().unwrap().len(), 2);
    }

    fn listed(names: &[&str]) -> Vec<Value> {
        names
            .iter()
            .map(|name| {
                json!({"name": name, "description": format!("{name} tool."),
                "input_schema": {"type": "object"}})
            })
            .collect()
    }

    /// A tool entry as Claude Code sends it, already renamed for the model.
    fn entry(name: &str) -> String {
        format!(
            r#"{{"name":"{name}","description":"{name} tool.","input_schema":{{"type":"object"}}}}"#
        )
    }

    fn offered(names: &[&str]) -> BTreeSet<String> {
        names.iter().map(|name| (*name).to_owned()).collect()
    }

    fn body(tools: &[&str], messages: &str) -> Vec<u8> {
        let tools: Vec<String> = tools
            .iter()
            .map(|name| match *name {
                "tool_search" => {
                    r#"{"type":"tool_search_tool_regex","name":"tool_search"}"#.to_owned()
                }
                name => entry(name),
            })
            .collect();
        format!(
            r#"{{"tools":[{}],"messages":[{messages}]}}"#,
            tools.join(",")
        )
        .into_bytes()
    }

    #[test]
    fn an_offered_plan_tool_the_plan_removed_is_taken_out() {
        let sent = body(&["echo", "shout", "tool_search"], "");
        let rendered = render(&sent, &listed(&["echo"]), &offered(&["echo", "shout"])).unwrap();
        assert_eq!(rendered, body(&["echo", "tool_search"], ""));
    }

    #[test]
    fn plan_tools_stand_in_name_order_in_the_places_plan_tools_hold() {
        let sent = body(&["tool_search", "zeta", "alpha"], "");
        let rendered = render(
            &sent,
            &listed(&["alpha", "zeta"]),
            &offered(&["alpha", "zeta"]),
        )
        .unwrap();
        assert_eq!(rendered, body(&["tool_search", "alpha", "zeta"], ""));
    }

    #[test]
    fn a_removed_tool_a_reference_names_stays() {
        let reference = r#"{"role":"user","content":[{"type":"tool_result","tool_use_id":"t","content":[{"type":"tool_reference","tool_name":"mcp__thalamus__shout"}]}]}"#;
        let sent = body(&["shout", "echo"], reference);
        let rendered = render(&sent, &listed(&["echo"]), &offered(&["echo", "shout"])).unwrap();
        assert_eq!(rendered, body(&["echo", "shout"], reference));
    }

    /// A running Claude Code keeps a removed tool and lists an added one last; relaunched,
    /// it lists the plan's tools in name order. Both render to the same bytes.
    #[test]
    fn a_running_and_a_relaunched_process_send_the_same_tools() {
        let plan = listed(&["added", "echo", "knowhow"]);
        let running = render(
            &body(&["echo", "knowhow", "shout", "added"], ""),
            &plan,
            &offered(&["added", "echo", "knowhow", "shout"]),
        )
        .unwrap();
        let relaunched = render(
            &body(&["added", "echo", "knowhow"], ""),
            &plan,
            &offered(&["added", "echo", "knowhow"]),
        )
        .unwrap();
        assert_eq!(running, relaunched);
        assert_eq!(relaunched, body(&["added", "echo", "knowhow"], ""));
    }

    #[test]
    fn offered_plan_names_are_the_renamed_module_tools() {
        let sent = json!({"tools": [{"name": "mcp__thalamus__echo"}, {"name": "ToolSearch"},
            {"name": "DeferredToolPlaceholder"}]});
        assert_eq!(offered_plan_names(&sent), offered(&["echo"]));
    }
}
