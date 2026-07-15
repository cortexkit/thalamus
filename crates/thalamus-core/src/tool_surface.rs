//! Request-local authorization for provider-visible MCP tools.
//!
//! Claude Code's exact Anthropic `tools` array is the authority for what the model
//! can invoke on that request. U1 behavior must stay disabled unless exactly one
//! canonical `ctx_reduce` definition carries the schema agreed with Magic Context.

use serde_json::Value;

/// Provider-visible name produced by Claude Code for SUBC's Magic Context tool.
pub const CTX_REDUCE_TOOL_NAME: &str = "mcp__subc__magic-context_ctx_reduce";

/// Return the exact authorized tool name when the request exposes one canonical
/// `ctx_reduce` definition. Missing, malformed, duplicate, renamed, or schema-drifted
/// definitions fail closed to `None`.
pub fn authorized_ctx_reduce_tool(request: &Value) -> Option<&'static str> {
    let tools = request.as_object()?.get("tools")?.as_array()?;
    let mut matching = tools.iter().filter(|tool| {
        tool.as_object()
            .and_then(|tool| tool.get("name"))
            .and_then(Value::as_str)
            == Some(CTX_REDUCE_TOOL_NAME)
    });

    let tool = matching.next()?;
    if matching.next().is_some() {
        return None;
    }

    let schema = tool.as_object()?.get("input_schema")?;
    canonical_ctx_reduce_schema(schema).then_some(CTX_REDUCE_TOOL_NAME)
}

fn canonical_ctx_reduce_schema(schema: &Value) -> bool {
    let Some(schema) = schema.as_object() else {
        return false;
    };
    if schema.len() != 4
        || schema.get("type").and_then(Value::as_str) != Some("object")
        || schema.get("additionalProperties").and_then(Value::as_bool) != Some(false)
    {
        return false;
    }

    let Some(required) = schema.get("required").and_then(Value::as_array) else {
        return false;
    };
    if required.len() != 1 || required[0].as_str() != Some("drop") {
        return false;
    }

    let Some(properties) = schema.get("properties").and_then(Value::as_object) else {
        return false;
    };
    if properties.len() != 1 {
        return false;
    }
    let Some(drop_schema) = properties.get("drop").and_then(Value::as_object) else {
        return false;
    };
    drop_schema.len() == 1 && drop_schema.get("type").and_then(Value::as_str) == Some("string")
}

#[cfg(test)]
mod tests {
    use serde_json::{json, Value};

    use super::{authorized_ctx_reduce_tool, CTX_REDUCE_TOOL_NAME};

    fn canonical_tool() -> Value {
        json!({
            "name": CTX_REDUCE_TOOL_NAME,
            "description": "Queue tagged context for reduction.",
            "input_schema": {
                "type": "object",
                "properties": {"drop": {"type": "string"}},
                "required": ["drop"],
                "additionalProperties": false
            }
        })
    }

    #[test]
    fn exact_single_definition_authorizes() {
        let request = json!({
            "tools": [
                {"name": "Read", "input_schema": {"type": "object"}},
                canonical_tool()
            ]
        });
        assert_eq!(
            authorized_ctx_reduce_tool(&request),
            Some(CTX_REDUCE_TOOL_NAME)
        );
    }

    #[test]
    fn missing_or_non_array_tools_fail_closed() {
        assert_eq!(authorized_ctx_reduce_tool(&json!({})), None);
        assert_eq!(authorized_ctx_reduce_tool(&json!({"tools": null})), None);
        assert_eq!(
            authorized_ctx_reduce_tool(&json!({"tools": {"name": CTX_REDUCE_TOOL_NAME}})),
            None
        );
    }

    #[test]
    fn renamed_or_bare_names_do_not_authorize() {
        for name in [
            "ctx_reduce",
            "magic-context_ctx_reduce",
            "mcp__other__magic-context_ctx_reduce",
            "mcp__subc__magic-context_ctx_reduce_v2",
        ] {
            let mut tool = canonical_tool();
            tool["name"] = json!(name);
            assert_eq!(
                authorized_ctx_reduce_tool(&json!({"tools": [tool]})),
                None,
                "unexpected authorization for {name}"
            );
        }
    }

    #[test]
    fn duplicate_canonical_names_fail_closed() {
        assert_eq!(
            authorized_ctx_reduce_tool(&json!({
                "tools": [canonical_tool(), canonical_tool()]
            })),
            None
        );
    }

    #[test]
    fn schema_drift_fails_closed() {
        let cases = [
            json!({
                "type": "object",
                "properties": {"drop": {"type": "string"}},
                "required": ["drop"]
            }),
            json!({
                "type": "object",
                "properties": {"drop": {"type": "integer"}},
                "required": ["drop"],
                "additionalProperties": false
            }),
            json!({
                "type": "object",
                "properties": {
                    "drop": {"type": "string"},
                    "extra": {"type": "string"}
                },
                "required": ["drop"],
                "additionalProperties": false
            }),
            json!({
                "type": "object",
                "properties": {"drop": {"type": "string", "minLength": 1}},
                "required": ["drop"],
                "additionalProperties": false
            }),
            json!({
                "type": "object",
                "properties": {"drop": {"type": "string"}},
                "required": ["drop", "extra"],
                "additionalProperties": false
            }),
            json!({
                "type": "object",
                "properties": {"drop": {"type": "string"}},
                "required": ["drop"],
                "additionalProperties": true
            }),
        ];

        for schema in cases {
            let mut tool = canonical_tool();
            tool["input_schema"] = schema;
            assert_eq!(authorized_ctx_reduce_tool(&json!({"tools": [tool]})), None);
        }
    }

    #[test]
    fn unrelated_malformed_tools_do_not_change_exact_authorization() {
        let request = json!({
            "tools": [
                null,
                {"name": 7},
                {"name": "Read"},
                canonical_tool()
            ]
        });
        assert_eq!(
            authorized_ctx_reduce_tool(&request),
            Some(CTX_REDUCE_TOOL_NAME)
        );
    }
}
