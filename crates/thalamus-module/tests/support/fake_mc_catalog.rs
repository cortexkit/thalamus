//! A stand-in for Magic Context's `tool.catalog`, shared by the gateway's in-crate
//! fake provider and the real-daemon mock so both answer the way ck-mc does.
//!
//! What it reproduces from ck-mc:
//! - Each preset serves a fixed tool set, which depends on whether the session
//!   compacts. A request asks for the compacting set with the provider's own
//!   param, `params.compacting: true`.
//! - A preflight carries no `composition` (the tool-provider contract keeps it off a
//!   preflight); one that does is refused. A compacting preflight answers the
//!   compacting tools and, when asked, the same compacting text the composed
//!   request returns, with no `composition_digest`.
//! - A composed request lists the provider's tools under `providers`, and is
//!   refused unless that list is exactly the set the request serves. Its
//!   `params.compacting` must agree with whether its composition names this
//!   provider (ck-mc compares with `magic-context`; a mock running under another
//!   id compares with its own) under `compaction: {provider}`.
//! - A text item must name the tool item's preset (absent means `head`) and the
//!   same `compacting` value.
//! - A `ctx_*` tool call passes the authority gate only when the catalog the
//!   session was admitted with serves it.
//! - The tool-provider `role.describe` advertises `compacting-preflight/v1`, or,
//!   in the variant that predates it, does not.
// Each including test target uses only part of this stand-in.
#![allow(dead_code)]
use cortexkit_role_tool_provider::catalog::{composition_digest, system_text_digest};
use serde_json::{json, Value};
use std::collections::BTreeSet;

pub const MODULE: &str = "magic-context";
pub const COMPACTING_TEXT: &str = "Async context guidance.";
pub const PLAIN_TEXT: &str = "Async context guidance without compaction.";

/// A refusal as ck-mc answers it: an error code, a message, and the field at fault.
#[derive(Debug)]
pub struct Refusal {
    pub code: &'static str,
    pub message: String,
    pub field: &'static str,
}
fn invalid(field: &'static str, message: impl Into<String>) -> Refusal {
    Refusal {
        code: "invalid_request",
        message: message.into(),
        field,
    }
}

/// The tools a preset serves, sorted, compacting or not.
pub fn served(preset: &str, compacting: bool) -> &'static [&'static str] {
    match (preset, compacting) {
        ("head", true) => &[
            "ctx_expand",
            "ctx_memory",
            "ctx_note",
            "ctx_reduce",
            "ctx_search",
        ],
        ("worker", true) => &["ctx_expand", "ctx_reduce", "ctx_search"],
        ("head", false) => &["ctx_memory", "ctx_note", "ctx_search"],
        _ => &[],
    }
}

/// The answer to one `tool.catalog` request's `arguments`, or ck-mc's refusal,
/// for a provider whose module id is `own`.
pub fn answer(own: &str, arguments: &Value) -> Result<Value, Refusal> {
    let preset = match arguments.get("preset") {
        None => "head",
        Some(Value::String(name)) if name == "head" || name == "worker" => name,
        Some(_) => return Err(invalid("preset", "unserved preset")),
    };
    let compacting = arguments["params"]["compacting"] == true;
    if let Some(item) = arguments.get("system_text") {
        if item["preset"].as_str() != Some(preset) {
            return Err(invalid(
                "system_text.preset",
                "the text item's preset must be the tool item's",
            ));
        }
        if (item["params"]["compacting"] == true) != compacting {
            return Err(invalid(
                "system_text.params.compacting",
                "the text item's compacting must be the tool item's",
            ));
        }
    }
    let serving = served(preset, compacting);
    let composition_digest = match arguments.get("composition") {
        None => None,
        Some(composition) if composition.get("providers").is_none() => {
            return Err(invalid("composition", "a preflight carries no composition"))
        }
        Some(composition) => {
            let names_self = match composition.get("compaction") {
                None => false,
                Some(item) => {
                    item["provider"]
                        .as_str()
                        .filter(|provider| !provider.is_empty())
                        .ok_or_else(|| invalid("composition.compaction", "needs a provider"))?
                        == own
                }
            };
            if names_self != compacting {
                return Err(invalid(
                    "params.compacting",
                    "compacting must agree with the composition's compaction provider",
                ));
            }
            let listed: BTreeSet<&str> = composition["providers"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|entry| entry["provider"] == own)
                .flat_map(|entry| entry["tools"].as_array().into_iter().flatten())
                .filter_map(|tool| tool["name"].as_str())
                .collect();
            let serving_set: BTreeSet<&str> = serving.iter().copied().collect();
            if listed != serving_set {
                return Err(invalid(
                    "composition",
                    format!(
                        "the composition lists {listed:?} under {own}, but this request serves {serving_set:?}"
                    ),
                ));
            }
            Some(composition_digest(composition).expect("composition digest"))
        }
    };
    let tools: Vec<Value> = serving
        .iter()
        .map(|name| {
            json!({"name":name,"input_schema":{"type":"object"},"schema_digest":"a".repeat(64),"semantics":1,"capabilities":[format!("magic-context:{name}/v1")]})
        })
        .collect();
    let mut answer = json!({"generation":"1","catalog_digest":"catalog","tools":tools});
    if let Some(digest) = &composition_digest {
        answer["composition_digest"] = json!(digest);
    }
    if arguments.get("system_text").is_some() {
        let text = if compacting {
            COMPACTING_TEXT
        } else {
            PLAIN_TEXT
        };
        let mut item = json!({"preflight_digest":"preflight","text":text,"item_digest":system_text_digest(text),"tool_names":serving});
        if let Some(digest) = &composition_digest {
            item["composition_digest"] = json!(digest);
        }
        answer["system_text"] = item;
    }
    Ok(answer)
}

/// The tool-provider `role.describe` answer, with or without the capability that
/// says a preflight may ask for the compacting tools.
pub fn tool_describe(compacting_preflight: bool) -> Value {
    let capabilities: &[&str] = if compacting_preflight {
        &["compacting-preflight/v1"]
    } else {
        &[]
    };
    json!({"majors":[{"version":"tool-provider/v1","ops":["role.describe","tool.catalog"],"stability":"alpha"}],"implementation_version":"fake-mc","capabilities":capabilities})
}

/// The tools a composed answer admitted for its session; a preflight admits none.
pub fn admitted(own: &str, arguments: &Value) -> Option<BTreeSet<String>> {
    if !arguments
        .get("composition")
        .is_some_and(|c| c.get("providers").is_some())
    {
        return None;
    }
    let answer = answer(own, arguments).ok()?;
    Some(
        answer["tools"]
            .as_array()?
            .iter()
            .filter_map(|tool| tool["name"].as_str().map(str::to_owned))
            .collect(),
    )
}

/// ck-mc's authority gate for a tool call: a `ctx_*` tool runs only when the
/// session's admitted catalog serves it.
pub fn gate(admitted: Option<&BTreeSet<String>>, tool: &str) -> Result<(), Refusal> {
    if !tool.starts_with("ctx_") || admitted.is_some_and(|tools| tools.contains(tool)) {
        Ok(())
    } else {
        Err(Refusal {
            code: "tool_not_served",
            message: format!("{tool} is not served by this session's catalog"),
            field: "name",
        })
    }
}
