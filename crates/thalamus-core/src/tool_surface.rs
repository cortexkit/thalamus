//! Request-local authorization for provider-visible MCP tools.
//!
//! Claude Code's exact Anthropic `tools` array is the authority for what the model
//! can invoke on that request. U1 behavior must stay disabled unless exactly one
//! canonical `ctx_reduce` definition carries the schema agreed with Magic Context.

use serde_json::Value;

/// Provider-visible name produced by Claude Code for SUBC's Magic Context tool.
///
/// This embeds the compaction module's id, so the module renaming itself changes this
/// string. That case classifies as [`ReduceToolSurface::Absent`] and is indistinguishable
/// here from a harness that offers no reduction tool at all -- the request carries no
/// evidence that separates them. A rename is therefore a coordinated change: this
/// constant moves with it, and until it does, reduction is off with nothing to see.
pub const CTX_REDUCE_TOOL_NAME: &str = "mcp__subc__magic-context_ctx_reduce";

/// How a request's tool array bears on the reduction surface.
///
/// The distinction between the two negative cases is worth carrying: one means the
/// harness is simply not offering the tool, the other means it is offering something
/// under the authorized name that this build will not accept. Both disable reduction
/// identically, but only the second indicates a mismatch between the two sides, and
/// without separating them that mismatch is indistinguishable from ordinary absence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReduceToolSurface {
    /// No tool carrying the authorized name appears in the request. Covers both a
    /// harness that offers no reduction tool and one offering it under a different
    /// name; nothing in the request distinguishes those.
    Absent,
    /// Exactly one definition, matching the canonical shape.
    Authorized(&'static str),
    /// The authorized name is present, but the definition is not one this build will
    /// accept: duplicated, missing its schema, or schema-drifted. Fails closed.
    Unauthorized,
}

/// Classify a request's reduction tool surface.
///
/// Authorization is exact by design. The reduction tool drives a destructive path, so a
/// definition looser than the canonical one could let a model pass arguments the
/// effector never validated; anything unrecognized is refused rather than interpreted.
pub fn classify_ctx_reduce_tool(request: &Value) -> ReduceToolSurface {
    let Some(tools) = request
        .as_object()
        .and_then(|request| request.get("tools"))
        .and_then(Value::as_array)
    else {
        return ReduceToolSurface::Absent;
    };
    let mut matching = tools.iter().filter(|tool| {
        tool.as_object()
            .and_then(|tool| tool.get("name"))
            .and_then(Value::as_str)
            == Some(CTX_REDUCE_TOOL_NAME)
    });

    let Some(tool) = matching.next() else {
        return ReduceToolSurface::Absent;
    };
    if matching.next().is_some() {
        return ReduceToolSurface::Unauthorized;
    }

    match tool.as_object().and_then(|tool| tool.get("input_schema")) {
        Some(schema) if canonical_ctx_reduce_schema(schema) => {
            ReduceToolSurface::Authorized(CTX_REDUCE_TOOL_NAME)
        }
        _ => ReduceToolSurface::Unauthorized,
    }
}

/// Return the exact authorized tool name when the request exposes one canonical
/// `ctx_reduce` definition. Missing, malformed, duplicate, renamed, or schema-drifted
/// definitions fail closed to `None`.
pub fn authorized_ctx_reduce_tool(request: &Value) -> Option<&'static str> {
    match classify_ctx_reduce_tool(request) {
        ReduceToolSurface::Authorized(name) => Some(name),
        ReduceToolSurface::Absent | ReduceToolSurface::Unauthorized => None,
    }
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
    if drop_schema.get("type").and_then(Value::as_str) != Some("string") {
        return false;
    }
    // `drop` may carry a string `description` and nothing else. Magic Context documents
    // the tag syntax there, and a description changes what the model reads, never what
    // the schema accepts. Every other key could constrain or widen the argument, so it
    // stays refused.
    drop_schema.iter().all(|(key, value)| match key.as_str() {
        "type" => true,
        "description" => value.is_string(),
        _ => false,
    })
}

#[cfg(test)]
mod tests {
    use serde_json::{json, Value};

    use super::{
        authorized_ctx_reduce_tool, classify_ctx_reduce_tool, ReduceToolSurface,
        CTX_REDUCE_TOOL_NAME,
    };

    /// The definition observed from a harness whose schema had drifted: permissive
    /// additional properties and no `required` array. It carries the authorized name, so
    /// it must classify as refused rather than as the tool being absent — the two look
    /// identical downstream and only this distinction reveals the mismatch.
    #[test]
    fn drifted_schema_under_the_authorized_name_is_refused_not_absent() {
        let request = json!({
            "tools": [{
                "name": CTX_REDUCE_TOOL_NAME,
                "description": "subc tool magic-context_ctx_reduce",
                "input_schema": {
                    "type": "object",
                    "properties": {"drop": {"type": "string"}},
                    "additionalProperties": true
                }
            }]
        });
        assert_eq!(
            classify_ctx_reduce_tool(&request),
            ReduceToolSurface::Unauthorized
        );
        assert_eq!(authorized_ctx_reduce_tool(&request), None);
    }

    #[test]
    fn a_request_without_the_tool_is_absent_not_refused() {
        let request = json!({"tools": [{"name": "mcp__other__tool", "input_schema": {}}]});
        assert_eq!(
            classify_ctx_reduce_tool(&request),
            ReduceToolSurface::Absent
        );
        let no_tools = json!({"model": "claude"});
        assert_eq!(
            classify_ctx_reduce_tool(&no_tools),
            ReduceToolSurface::Absent
        );
    }

    #[test]
    fn duplicate_definitions_are_refused_rather_than_absent() {
        let request = json!({"tools": [canonical_tool(), canonical_tool()]});
        assert_eq!(
            classify_ctx_reduce_tool(&request),
            ReduceToolSurface::Unauthorized
        );
    }

    #[test]
    fn the_canonical_definition_authorizes() {
        let request = json!({"tools": [canonical_tool()]});
        assert_eq!(
            classify_ctx_reduce_tool(&request),
            ReduceToolSurface::Authorized(CTX_REDUCE_TOOL_NAME)
        );
    }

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

    /// Drift shapes that ADD to the canonical schema rather than altering what is already
    /// there.
    ///
    /// These are the easiest kind of drift to introduce, because each one reads as a
    /// harmless annotation on the publishing side: a documentation key, a widened type, a
    /// convenience spelling of a single-element list. Every one of them changes what the
    /// declaration permits, so each must be refused as firmly as an outright wrong schema.
    /// Without a vector apiece, the corresponding checks can be deleted and the suite still
    /// passes.
    #[test]
    fn schema_additions_and_loosenings_fail_closed() {
        let cases = [
            // An extra top-level key. Harmless-looking, but it means the declaration says
            // something this build has never agreed to.
            json!({
                "type": "object",
                "properties": {"drop": {"type": "string"}},
                "required": ["drop"],
                "additionalProperties": false,
                "title": "Reduce context"
            }),
            json!({
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "type": "object",
                "properties": {"drop": {"type": "string"}},
                "required": ["drop"],
                "additionalProperties": false
            }),
            // A root type that is not an object at all.
            json!({
                "type": "string",
                "properties": {"drop": {"type": "string"}},
                "required": ["drop"],
                "additionalProperties": false
            }),
            // `required` given as a bare string rather than a list. Some generators emit
            // this for a single required field; it is not the shape that was agreed.
            json!({
                "type": "object",
                "properties": {"drop": {"type": "string"}},
                "required": "drop",
                "additionalProperties": false
            }),
            json!({
                "type": "object",
                "properties": {"drop": {"type": "string"}},
                "required": null,
                "additionalProperties": false
            }),
        ];

        for schema in cases {
            let mut tool = canonical_tool();
            tool["input_schema"] = schema.clone();
            assert_eq!(
                authorized_ctx_reduce_tool(&json!({"tools": [tool]})),
                None,
                "authorized a non-canonical schema: {schema}"
            );
        }
    }

    /// The definition Magic Context's bridge has advertised since 2026-09-25 (exchange
    /// 13645 onwards): `drop` documents the tag syntax in a description. Refusing it
    /// switched reduction off on every Claude Code session.
    #[test]
    fn the_documented_drop_schema_the_bridge_advertises_authorizes() {
        let mut tool = canonical_tool();
        tool["input_schema"] = json!({
            "type": "object",
            "properties": {"drop": {
                "description": "Tag IDs to drop: \"3-5\", \"1,2,9\", \"1-5,8,12-15\".",
                "type": "string"
            }},
            "required": ["drop"],
            "additionalProperties": false
        });
        assert_eq!(
            classify_ctx_reduce_tool(&json!({"tools": [tool]})),
            ReduceToolSurface::Authorized(CTX_REDUCE_TOOL_NAME)
        );
    }

    /// A description is the only key `drop` may add, and it has to be text. Anything that
    /// constrains or widens the argument, or a description that isn't a string, still
    /// fails closed.
    #[test]
    fn drop_accepts_only_a_string_description_beside_its_type() {
        let refused = [
            json!({"type": "string", "description": 7}),
            json!({"type": "string", "description": null}),
            json!({"type": "string", "description": "tags", "pattern": "^[0-9]+$"}),
            json!({"type": "string", "description": "tags", "enum": ["1"]}),
            json!({"type": "string", "title": "Drop"}),
            json!({"description": "tags"}),
            json!({"type": "integer", "description": "tags"}),
        ];
        for drop in refused {
            let mut tool = canonical_tool();
            tool["input_schema"]["properties"]["drop"] = drop.clone();
            assert_eq!(
                classify_ctx_reduce_tool(&json!({"tools": [tool]})),
                ReduceToolSurface::Unauthorized,
                "authorized a drop schema it must refuse: {drop}"
            );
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
