use super::read_tool;
use crate::runner::{test_fakes::FakeProvider, Binding, Runner};
use base64::{engine::general_purpose::STANDARD, Engine};
use cortexkit_role_llm_runner::{
    capabilities::TOOL_MEDIA_REFS,
    content_digest::sha256_hex,
    display::{project, DisplayPart},
};
use serde_json::{json, Value};
use std::{fs, path::PathBuf};

const PNG: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGNgYPgPAAEDAQAIicLsAAAAAElFTkSuQmCC";
const IMAGE_TEXT: &str = "Read image attachment (image/png, 1×1, 69 B).";

pub(crate) fn image_input() -> Value {
    let mut input = read_tool::input(false);
    input["path"] = json!("fixture.png");
    input
}

/// The hosted plans expose the provider's `read`, not the host's built-in. The stand-in provider
/// returns the PNG file in the same image block that the real provider sends.
pub(crate) fn plan(provider: &FakeProvider) -> (Value, Vec<u8>) {
    let png = STANDARD.decode(PNG).unwrap();
    (plan_of(provider, IMAGE_TEXT, "image/png", &png), png)
}

/// A drawing of 1600 by 1000 pixels as lossless WebP: large enough for a program that makes large
/// pictures smaller.
pub(crate) const WEBP: &[u8] = include_bytes!("testdata/tool-picture.webp");

/// [`plan`] with a tool that returns a lossless WebP.
pub(crate) fn webp_plan(provider: &FakeProvider) -> Value {
    let text = "Read image attachment (image/webp, 1600×1000).";
    plan_of(provider, text, "image/webp", WEBP)
}

/// The model got the tool's WebP byte for byte, and as one: the program neither left it out nor
/// drew it again in another form.
pub(crate) fn check_webp_reached(requests: &[Value]) {
    let data = STANDARD.encode(WEBP);
    let newest = requests.last().expect("a model request").to_string();
    let pictures: Vec<_> = ["image/webp", "image/png", "image/jpeg", "image/gif"]
        .into_iter()
        .filter(|mime| {
            newest.contains(&format!("\"{mime}\"")) || newest.contains(&format!("data:{mime};"))
        })
        .collect();
    assert!(
        newest.contains(&data),
        "the model didn't get the tool's bytes; the request names {pictures:?}"
    );
    assert_eq!(pictures, ["image/webp"]);
}

fn plan_of(provider: &FakeProvider, text: &str, mime: &str, picture: &[u8]) -> Value {
    let plan = read_tool::plan(provider);
    provider
        .tool_replies_by_input
        .lock()
        .unwrap()
        .get_mut(&("aft".into(), "read".into()))
        .unwrap()
        .push((
            image_input(),
            Ok(json!({"content": [
                {"type": "text", "text": text},
                {"type": "image", "mimeType": mime, "data": STANDARD.encode(picture)}
            ]})),
        ));
    plan
}

async fn call(runner: &Runner, binding: &Binding, method: &str, params: Value) -> String {
    let request = json!({"method": method, "params": params}).to_string();
    Box::pin(runner.dispatch(binding, request.as_bytes()))
        .await
        .unwrap_or_else(|refusal| panic!("{method} refused: {refusal:?}"))
}

/// The serialized output subtrees in a raw page, in the order the host serves them.
fn tool_outputs(page: &str, host: &str) -> Vec<String> {
    let page: Value = serde_json::from_str(page).unwrap();
    read_tool::parts(&page["messages"])
        .flat_map(|entry| {
            let message = &entry["message"];
            match host {
                "opencode2" if message["type"] == "assistant" => {
                    read_tool::parts(&message["content"])
                        .filter(|part| part["type"] == "tool")
                        .filter_map(|part| part["state"].get("content"))
                        .collect::<Vec<_>>()
                }
                "claude-code" => read_tool::parts(&message["content"])
                    .filter(|part| part["type"] == "tool_result")
                    .map(|part| &part["content"])
                    .collect(),
                "pi" if message["message"]["role"] == "toolResult" => {
                    vec![&message["message"]["content"]]
                }
                _ => Vec::new(),
            }
        })
        .map(Value::to_string)
        .collect()
}

pub(crate) async fn check_and_record(
    runner: &Runner,
    binding: &Binding,
    host: &str,
    profile: &str,
    from: u64,
    png: &[u8],
) {
    let describe = call(runner, binding, "role.describe", json!({})).await;
    let describe: Value = serde_json::from_str(&describe).unwrap();
    assert!(read_tool::parts(&describe["capabilities"]).any(|cap| cap == TOOL_MEDIA_REFS));

    let raw_page = call(
        runner,
        binding,
        "session.read",
        json!({"from_ordinal": from, "media": "media_refs", "tool_media": "refs"}),
    )
    .await;
    let plain = call(
        runner,
        binding,
        "session.read",
        json!({"from_ordinal": from, "media": "media_refs"}),
    )
    .await;
    let inline = call(
        runner,
        binding,
        "session.read",
        json!({"from_ordinal": from, "media": "inline"}),
    )
    .await;
    let inline_outputs = tool_outputs(&inline, host);
    assert_eq!(inline_outputs.len(), 2, "{inline}");
    assert!(inline_outputs
        .iter()
        .any(|output| output.contains("reason=not_requested")));
    assert_eq!(tool_outputs(&plain, host), inline_outputs);
    assert!(
        !raw_page.contains(PNG),
        "the page carried inline image bytes"
    );
    let page: Value = serde_json::from_str(&raw_page).unwrap();
    let parts: Vec<_> = read_tool::parts(&page["messages"])
        .flat_map(|entry| project(profile, &entry["message"], None).unwrap().parts)
        .collect();
    let sha256 = sha256_hex(png);
    for (path, text) in [
        ("fixture.png", IMAGE_TEXT),
        ("src/search.rs", read_tool::SOURCE),
    ] {
        let call = parts
            .iter()
            .find_map(|part| match part {
                DisplayPart::ToolCall(call) if call.name == "read" => {
                    let args: Value = serde_json::from_str(&call.arguments).unwrap();
                    (args["path"] == path).then_some(call)
                }
                _ => None,
            })
            .unwrap_or_else(|| panic!("missing read call for {path}: {page}"));
        let result = parts
            .iter()
            .find_map(|part| match part {
                DisplayPart::ToolResult(result) if result.tool_call_id == call.tool_call_id => {
                    Some(result)
                }
                _ => None,
            })
            .unwrap_or_else(|| panic!("missing result for {path}: {page}"));
        assert!(!result.is_error, "{result:?}");
        assert_eq!(result.content, text);
        if path == "fixture.png" {
            assert_eq!(result.files.len(), 1, "{result:?}");
            assert_eq!(
                serde_json::to_value(&result.files[0].media).unwrap(),
                json!({
                    "type": "media_ref", "kind": "image", "mime": "image/png", "byte_size": png.len(),
                    "sha256": sha256, "width": 1, "height": 1
                })
            );
        } else {
            assert!(result.files.is_empty(), "{result:?}");
        }
    }

    let raw_media = call(
        runner,
        binding,
        "session.media_read",
        json!({"sha256": sha256, "offset": 0, "length": png.len()}),
    )
    .await;
    let media: Value = serde_json::from_str(&raw_media).unwrap();
    assert_eq!(media["size"], png.len());
    assert_eq!(media["mime"], "image/png");
    let decoded = STANDARD.decode(media["data"].as_str().unwrap()).unwrap();
    assert_eq!(decoded, png);
    assert_eq!(sha256_hex(&decoded), sha256);

    if let Some(dir) = std::env::var_os("THALAMUS_TOOL_MEDIA_SAMPLES") {
        let dir = PathBuf::from(dir).join(host);
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("session-read.json"), raw_page).unwrap();
        fs::write(dir.join("session-read-plain.json"), plain).unwrap();
        fs::write(dir.join("session-media-read.json"), raw_media).unwrap();
    }
}
