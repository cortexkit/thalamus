//! Which Claude Code requests the gateway serves, and the request the model sees.
//!
//! Only the main thread's model requests go on. Claude Code's other calls (the summary
//! request of its own compaction, a subagent's requests, token counting, title or quota
//! probes) are refused: the session's history is the runner's to shape, and nothing but
//! the main loop may spend the account on its behalf.
//!
//! A main request reaches the model with the plan's own tool names: Claude Code knows
//! each plan tool by its MCP name, and the gateway renames it (in the tool list, in every
//! earlier tool call of the history, and in `tool_choice`) by the rule in
//! [`crate::claude_code::tool_names`]. The `DeferredToolPlaceholder` tool Claude Code
//! always offers is taken out. A person's prompt or steer that Claude Code holds with the
//! mark the host put in front of it, so Claude Code wouldn't take it for one of its
//! commands, loses that mark ([`crate::claude_code::stream::prompt_text`]). Every other
//! byte goes on as Claude Code wrote it.

use super::scan::{self, Edits, Malformed, Span};
use crate::claude_code::stream::prompt_text;
use crate::claude_code::tool_names;
use hyper::{http::request::Parts, HeaderMap, Method};
use serde_json::Value;
use std::collections::BTreeSet;

/// The header that names a subagent on its requests; the main thread's requests lack it.
pub(super) const AGENT_HEADER: &str = "x-claude-code-agent-id";

/// The beta every main-loop request of Claude Code carries. Its own compaction summary
/// request carries every other beta of the main loop, but not this one.
pub(super) const MAIN_LOOP_BETA: &str = "claude-code-20250219";

/// The stub tool Claude Code offers to keep deferred tool loading on. It is never meant
/// to be called, and the plan doesn't offer it, so the model doesn't see it.
pub(crate) const PLACEHOLDER_TOOL: &str = "DeferredToolPlaceholder";

/// Why a request is not one the gateway serves.
pub(super) type NotServed = &'static str;

/// Whether this is a main-thread model request: a `POST` to the Messages endpoint, from
/// the main thread (no subagent header), carrying the main-loop beta and offering tools.
pub(super) fn main_thread(parts: &Parts, body: &Value) -> Result<(), NotServed> {
    if parts.method != Method::POST || parts.uri.path() != "/v1/messages" {
        return Err("only Claude Code's main-thread model requests are served");
    }
    if parts.headers.contains_key(AGENT_HEADER) {
        return Err("a subagent's requests are not served");
    }
    if !betas(&parts.headers).any(|beta| beta == MAIN_LOOP_BETA) {
        return Err("only Claude Code's main-loop requests are served, not its side requests");
    }
    if !body
        .get("tools")
        .and_then(Value::as_array)
        .is_some_and(|tools| !tools.is_empty())
    {
        return Err("a request that offers no tools is not a main-loop request");
    }
    Ok(())
}

/// Every beta named on the request's `anthropic-beta` lines.
pub(super) fn betas(headers: &HeaderMap) -> impl Iterator<Item = &str> {
    headers
        .get_all("anthropic-beta")
        .iter()
        .filter_map(|line| line.to_str().ok())
        .flat_map(|line| line.split(','))
        .map(str::trim)
}

/// A main request as the model sees it.
#[derive(Debug)]
pub(super) struct ModelRequest {
    /// The body to send.
    pub body: Vec<u8>,
    /// The plan tools this request offers, by the names the model sees. A tool call in the
    /// response naming one of them is renamed back for Claude Code.
    pub offered: BTreeSet<String>,
}

/// Rename the plan's tools to the names the model sees, take the placeholder tool out, and
/// take the host's mark off each message's first text, changing only those spans of
/// `body`.
pub(super) fn to_model_names(body: &[u8]) -> Result<ModelRequest, String> {
    let walk = |Malformed(at)| format!("the request body could not be walked at byte {at}");
    let top = scan::object(body, &scan::root(body).map_err(walk)?).map_err(walk)?;
    let mut edits = Edits::default();
    let mut offered = BTreeSet::new();

    if let Some(tools) = scan::member(&top, "tools").filter(|m| scan::is_array(body, &m.value)) {
        let items = scan::array(body, &tools.value).map_err(walk)?;
        let mut removed = Vec::new();
        let mut names = BTreeSet::new();
        for (index, item) in items.iter().enumerate() {
            let Some((span, name)) = named(body, item).map_err(walk)? else {
                continue;
            };
            if name == PLACEHOLDER_TOOL {
                removed.push(index);
                continue;
            }
            let shown = match tool_names::model_name(&name) {
                Some(model) => {
                    edits.replace(span, encoded(model));
                    offered.insert(model.to_owned());
                    model
                }
                None => name.as_str(),
            };
            // Two tools that end up with one name would be refused by the provider, and a
            // call to that name couldn't be told apart in the response.
            if !names.insert(shown.to_owned()) {
                return Err(format!("two tools would reach the model named {shown:?}"));
            }
        }
        for span in scan::removals(&items, &removed) {
            edits.remove(span);
        }
    }

    if let Some(choice) =
        scan::member(&top, "tool_choice").filter(|m| scan::is_object(body, &m.value))
    {
        let fields = scan::object(body, &choice.value).map_err(walk)?;
        let is_tool = scan::member(&fields, "type")
            .and_then(|kind| scan::string(body, &kind.value))
            .is_some_and(|kind| kind == "tool");
        if is_tool {
            rename(body, &fields, &mut edits);
        }
    }

    if let Some(messages) =
        scan::member(&top, "messages").filter(|m| scan::is_array(body, &m.value))
    {
        for message in scan::array(body, &messages.value).map_err(walk)? {
            if !scan::is_object(body, &message) {
                continue;
            }
            let fields = scan::object(body, &message).map_err(walk)?;
            // A person's prompt is a user message's string content or its first text
            // block, and a steer stands at the start of a message's first text: the places
            // the host's mark can stand. The model's own messages hold none.
            let role = scan::member(&fields, "role")
                .and_then(|role| scan::string(body, &role.value))
                .unwrap_or_default();
            let Some(content) = scan::member(&fields, "content") else {
                continue;
            };
            if !scan::is_array(body, &content.value) {
                unmark(body, &role, &content.value, &mut edits);
                continue;
            }
            let mut first_text = true;
            for block in scan::array(body, &content.value).map_err(walk)? {
                if !scan::is_object(body, &block) {
                    continue;
                }
                let fields = scan::object(body, &block).map_err(walk)?;
                let kind =
                    scan::member(&fields, "type").and_then(|kind| scan::string(body, &kind.value));
                match kind.as_deref() {
                    Some("tool_use") => rename(body, &fields, &mut edits),
                    Some("text") if first_text => {
                        first_text = false;
                        if let Some(text) = scan::member(&fields, "text") {
                            unmark(body, &role, &text.value, &mut edits);
                        }
                    }
                    _ => {}
                }
            }
        }
    }

    let body = edits.apply(body).map_err(walk)?;
    Ok(ModelRequest { body, offered })
}

/// Take the host's mark off the string literal at `literal`, the first text of a message
/// of `role`, removing only the mark's own bytes.
fn unmark(body: &[u8], role: &str, literal: &Span, edits: &mut Edits) {
    if let Some(mark) = body
        .get(literal.clone())
        .and_then(|literal| prompt_text::marked_literal(role, literal))
    {
        edits.remove(literal.start + mark.start..literal.start + mark.end);
    }
}

/// The span and value of the `name` member of the object at `item`, if it has a string
/// name.
fn named(body: &[u8], item: &Span) -> Result<Option<(Span, String)>, Malformed> {
    if !scan::is_object(body, item) {
        return Ok(None);
    }
    let fields = scan::object(body, item)?;
    Ok(scan::member(&fields, "name")
        .and_then(|name| scan::string(body, &name.value).map(|text| (name.value.clone(), text))))
}

/// Rename the object's `name` member to the model's name when it names a plan tool.
fn rename(body: &[u8], fields: &[scan::Member], edits: &mut Edits) {
    if let Some(name) = scan::member(fields, "name") {
        if let Some(claude) = scan::string(body, &name.value) {
            if let Some(model) = tool_names::model_name(&claude) {
                edits.replace(name.value.clone(), encoded(model));
            }
        }
    }
}

/// A name as a JSON string literal.
pub(super) fn encoded(name: &str) -> Vec<u8> {
    serde_json::to_vec(name).expect("a string always encodes")
}

#[cfg(test)]
mod tests {
    use super::to_model_names;
    use serde_json::{json, Value};

    fn renamed(body: &str) -> String {
        String::from_utf8(to_model_names(body.as_bytes()).unwrap().body).unwrap()
    }

    #[test]
    fn tool_choice_and_history_are_renamed_and_other_names_kept() {
        let body = r#"{"tools":[{"name":"mcp__thalamus__echo"},{"name":"web_search","type":"web_search_20250305"}],
 "tool_choice": {"type": "tool", "name": "mcp__thalamus__echo"},
 "messages":[{"role":"assistant","content":[{"name":"mcp__thalamus__echo","type":"tool_use","id":"t","input":{"name":"mcp__thalamus__x"}},
   {"type":"text","text":"mcp__thalamus__echo"},{"type":"server_tool_use","name":"mcp__thalamus__y"}]}]}"#;
        let expected = r#"{"tools":[{"name":"echo"},{"name":"web_search","type":"web_search_20250305"}],
 "tool_choice": {"type": "tool", "name": "echo"},
 "messages":[{"role":"assistant","content":[{"name":"echo","type":"tool_use","id":"t","input":{"name":"mcp__thalamus__x"}},
   {"type":"text","text":"mcp__thalamus__echo"},{"type":"server_tool_use","name":"mcp__thalamus__y"}]}]}"#;
        assert_eq!(renamed(body), expected);
        let request = to_model_names(body.as_bytes()).unwrap();
        assert_eq!(request.offered.into_iter().collect::<Vec<_>>(), ["echo"]);
    }

    #[test]
    fn the_placeholder_goes_wherever_it_stands() {
        let placeholder = r#"{"name":"DeferredToolPlaceholder","defer_loading":true}"#;
        let echo = r#"{"name":"mcp__thalamus__echo"}"#;
        for (tools, expected) in [
            (format!("[{placeholder},{echo}]"), r#"[{"name":"echo"}]"#),
            (format!("[{echo}, {placeholder}]"), r#"[{"name":"echo"}]"#),
            (format!("[ {placeholder} ]"), "[  ]"),
        ] {
            let out = renamed(&format!(r#"{{"tools":{tools},"messages":[]}}"#));
            assert_eq!(out, format!(r#"{{"tools":{expected},"messages":[]}}"#));
            serde_json::from_str::<Value>(&out).unwrap();
        }
    }

    #[test]
    fn two_tools_reaching_the_model_under_one_name_are_refused() {
        let body = json!({"tools":[{"name":"mcp__thalamus__Read"},{"name":"Read"}],"messages":[]});
        let error = to_model_names(body.to_string().as_bytes()).unwrap_err();
        assert!(error.contains("\"Read\""), "{error}");
    }

    #[test]
    fn a_name_written_with_escapes_is_still_renamed() {
        let out = renamed(r#"{"tools":[{"name":"mcp__thalamus__\u0065cho"}]}"#);
        assert_eq!(out, r#"{"tools":[{"name":"echo"}]}"#);
    }

    /// The host's mark comes off each message's first text where it stands (written as
    /// itself or escaped): at the start of a user message's text, and right after Claude
    /// Code's steer wrapper. A later text block, a tool result, the model's own text and a
    /// system message's leading mark keep it, and every other byte is as Claude Code wrote
    /// it. The session-file reader restores the same messages the same way, so what the
    /// model is sent and what readers are served agree.
    #[test]
    fn the_mark_comes_off_each_messages_first_text_and_nowhere_else() {
        use crate::claude_code::stream::prompt_text::restore_message;
        let m = "\u{E000}";
        let w = r"The user sent a new message while you were working:\n";
        let body = format!(
            r#"{{"tools":[],"messages":[
 {{"role":"user","content":"{m}/clear"}},
 {{"role":"system","content":[{{"type":"text","text":"{m}/kept"}}]}},
 {{"role":"assistant","content":[{{"type":"text","text":"{m}/kept"}}]}},
 {{"role":"user","content":[{{"type":"tool_result","tool_use_id":"t","content":[{{"type":"text","text":"{m}/kept"}}]}},
   {{"type":"text", "text" : "{m}{m}/once", "cache_control":{{"type":"ephemeral"}}}},{{"type":"text","text":"{m}/kept"}}]}},
 {{"role":"user","content":[{{"type":"text","text":"\uE000/escaped \u00e9"}}]}},
 {{"role":"system","content":[{{"type":"text","text":"{w}{m}/steer\n\nThis is how"}}]}},
 {{"role":"user","content":[{{"type":"tool_result","tool_use_id":"t","content":"r"}},{{"type":"text","text":"{w}\ue000/steer"}}]}},
 {{"role":"assistant","content":[{{"type":"text","text":"{w}{m}/kept"}}]}},
 {{"role":"user","content":"x{w}{m}/kept"}},
 {{"role":"user","content":"a /clear later"}}]}}"#
        );
        let expected = format!(
            r#"{{"tools":[],"messages":[
 {{"role":"user","content":"/clear"}},
 {{"role":"system","content":[{{"type":"text","text":"{m}/kept"}}]}},
 {{"role":"assistant","content":[{{"type":"text","text":"{m}/kept"}}]}},
 {{"role":"user","content":[{{"type":"tool_result","tool_use_id":"t","content":[{{"type":"text","text":"{m}/kept"}}]}},
   {{"type":"text", "text" : "{m}/once", "cache_control":{{"type":"ephemeral"}}}},{{"type":"text","text":"{m}/kept"}}]}},
 {{"role":"user","content":[{{"type":"text","text":"/escaped \u00e9"}}]}},
 {{"role":"system","content":[{{"type":"text","text":"{w}/steer\n\nThis is how"}}]}},
 {{"role":"user","content":[{{"type":"tool_result","tool_use_id":"t","content":"r"}},{{"type":"text","text":"{w}/steer"}}]}},
 {{"role":"assistant","content":[{{"type":"text","text":"{w}{m}/kept"}}]}},
 {{"role":"user","content":"x{w}{m}/kept"}},
 {{"role":"user","content":"a /clear later"}}]}}"#
        );
        assert_eq!(renamed(&body), expected);
        let mut read: Value = serde_json::from_str(&body).unwrap();
        for message in read["messages"].as_array_mut().unwrap() {
            restore_message(message);
        }
        assert_eq!(read, serde_json::from_str::<Value>(&expected).unwrap());
    }
}
