use crate::native_tools::Outcome;
use crate::runner::{test_fakes::FakeProvider, Binding, Runner};
use serde_json::{json, Value};
use std::{fs, path::PathBuf};

pub(crate) const SOURCE: &str =
    "167: pub struct SearchRequest {\n168:     pub query: String,\n169: }";
pub(crate) const ERROR: &str = "file not found";
pub(crate) const CLOSING: &str = "Done.";

pub(crate) fn input(failed: bool) -> Value {
    let path = if failed {
        "missing.rs"
    } else {
        "src/search.rs"
    };
    json!({"path": path, "startLine": 167, "endLine": 169})
}

pub(crate) fn plan(provider: &FakeProvider) -> Value {
    let tool = ("aft".into(), "read".into());
    provider.tool_schemas.lock().unwrap().insert(
        tool.clone(),
        json!({"type": "object", "properties": {"path": {"type": "string"},
            "startLine": {"type": "integer"}, "endLine": {"type": "integer"}},
            "required": ["path"]}),
    );
    provider.tool_replies_by_input.lock().unwrap().insert(
        tool,
        vec![
            (
                input(false),
                Ok(json!({"content": [{"type": "text", "text": SOURCE}]})),
            ),
            (
                input(true),
                Err(Outcome::ProviderError {
                    code: "not_found".into(),
                    message: ERROR.into(),
                    detail: Value::Null,
                }),
            ),
        ],
    );
    let mut plan: Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/fetch-plan-v1/broca-worker.json"
    ))
    .unwrap();
    plan["tool_items"] = json!([{"provider": "aft", "preset": "worker", "params": {}}]);
    plan["system_text_items"] = json!([]);
    plan["composition"]["providers"] = json!([{"provider": "aft",
        "tools": [{"name": "read", "capabilities": ["code.read/v1"]}]}]);
    plan["composition_digest"] = json!(cortexkit_role_tool_provider::catalog::composition_digest(
        &plan["composition"]
    )
    .unwrap());
    plan
}

pub(crate) async fn page(runner: &Runner, binding: &Binding, from: u64) -> String {
    let request = json!({"method": "session.read", "params": {"from_ordinal": from}}).to_string();
    Box::pin(runner.dispatch(binding, request.as_bytes()))
        .await
        .unwrap_or_else(|refusal| panic!("session.read refused: {refusal:?}"))
}

/// Write the response body without parsing or re-encoding it.
pub(crate) fn record(host: &str, body: &str) {
    let Some(dir) = std::env::var_os("THALAMUS_READ_TOOL_SAMPLES") else {
        return;
    };
    let dir = PathBuf::from(dir).join(host);
    fs::create_dir_all(&dir).unwrap();
    fs::write(dir.join("session-read.json"), body).unwrap();
}

pub(crate) fn parts(content: &Value) -> impl Iterator<Item = &Value> {
    content.as_array().into_iter().flatten()
}

pub(crate) fn check_source(content: &Value) {
    assert!(
        *content == SOURCE || *content == json!([{"type": "text", "text": SOURCE}]),
        "numbered lines missing from successful result: {content}"
    );
}
