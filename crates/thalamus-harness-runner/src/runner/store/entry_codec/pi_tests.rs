use super::*;
use crate::RunnerAssembly;
use cortexkit_role_llm_runner::read::ReadMessage;
use serde_json::json;
use sha2::{Digest, Sha256};

fn row(role: &str, content: Value) -> Value {
    json!({"type":"message", "id":"pi-entry", "timestamp":"2026-01-01T00:00:00Z",
        "message":{"role":role, "content":content}})
}

fn usage_row() -> Value {
    let mut row = row("assistant", json!([]));
    row["message"]["stopReason"] = json!("stop");
    row["message"]["usage"] = json!({"input":11,"cacheRead":0,"cacheWrite":0,"output":2});
    row
}

fn check_descriptors(row: &Value) -> Value {
    let (described, stored, _) = Pi.describe(row, false).unwrap();
    let mut read = ReadMessage::new(1, "pi-entry", described.serve(0).unwrap());
    read.digest = Some(described.digest);
    // The descriptor code's part digests, in the contract's own type: both serialize
    // as `{part, digest}`.
    read.part_digests = Some(
        described
            .part_digests
            .iter()
            .map(|d| serde_json::from_value(json!({"part": d.part, "digest": d.digest})).unwrap())
            .collect(),
    );
    read = read.with_part_keys(stored.iter().map(|part| part.part.clone()).collect());
    read.check_descriptor_rows("pi").unwrap();
    read.message
}

#[test]
fn pi_descriptor_read_preserves_bytes_without_fallback() {
    let row = row(
        "user",
        json!([
            {"type":"text", "text":"Look at this"},
            {"type":"image", "mimeType":"image/png", "data":"aGVsbG8="}
        ]),
    );
    let described = check_descriptors(&row);
    assert_eq!(
        serde_json::to_string(&described).unwrap(),
        concat!(
            r#"{"id":"pi-entry","message":{"content":[{"text":"Look at this","type":"text"},"#,
            r#"{"data":{"byte_size":5,"kind":"image","mime":"image/png","sha256":"2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824","type":"media_ref"},"mimeType":"image/png","type":"image"}],"#,
            r#""role":"user"},"timestamp":"2026-01-01T00:00:00Z","type":"message"}"#,
        )
    );
}

#[test]
fn pi_descriptor_read_describes_largest_native_text_parts_first() {
    let sizes = [
        128_000, 230_000, 160_000, 240_000, 180_000, 230_000, 180_000, 180_000, 180_000, 180_000,
        180_000, 180_000, 180_000, 180_000, 180_000, 180_000, 180_000, 180_000, 180_000,
    ];
    let content = sizes
        .into_iter()
        .enumerate()
        .map(|(index, size)| {
            assert!(size <= media::PART_INLINE_MAX);
            let prefix = format!("mixed-part-{index:02}:");
            let text = format!("{prefix}{}", "x".repeat(size - prefix.len()));
            json!({"type":"text", "text":text})
        })
        .collect();
    let inline = row("assistant", Value::Array(content));
    assert!(serde_json::to_vec(&inline).unwrap().len() > media::DESCRIPTOR_MESSAGE_MAX);
    let described = check_descriptors(&inline);
    assert!(serde_json::to_vec(&described).unwrap().len() <= media::DESCRIPTOR_MESSAGE_MAX);
    let selected: Vec<_> = described["message"]["content"]
        .as_array()
        .unwrap()
        .iter()
        .enumerate()
        .filter_map(|(index, part)| (part["text"]["type"] == "text_ref").then_some(index))
        .collect();
    assert_eq!(selected, [1, 3]);
    assert_eq!(
        described["message"]["content"][5], inline["message"]["content"][5],
        "the later tied part stays inline"
    );
}

#[test]
fn pi_large_tool_result_is_a_text_ref() {
    let text = "x".repeat(300 * 1024);
    let mut row = row("toolResult", json!([{"type":"text", "text":text}]));
    row["message"]["toolCallId"] = json!("call-1");
    row["message"]["details"] = json!({"nested":[{"a/b~c":text}]});
    let described = check_descriptors(&row);
    for reference in [
        &described["message"]["content"][0]["text"],
        &described["message"]["details"]["nested"][0]["a/b~c"],
    ] {
        assert_eq!(reference["type"], "text_ref");
        assert_eq!(reference["byte_size"], 300 * 1024);
        assert_eq!(
            reference["sha256"],
            format!("{:x}", Sha256::digest(text.as_bytes()))
        );
    }
    assert_eq!(described["message"]["toolCallId"], "call-1");
    assert_eq!(Pi.decode(&row).native_parts.unwrap().len(), 1);
}

#[test]
fn pi_image_arguments_and_thinking_descriptors_keep_identity_and_signatures() {
    let text = "a".repeat(300 * 1024);
    let signature = "s".repeat(300 * 1024);
    let row = row(
        "assistant",
        json!([
            {"type":"image", "mimeType":"image/png", "data":"aGVsbG8="},
            {"type":"toolCall", "id":"call-1", "name":"read", "arguments":{"path":text}},
            {"type":"thinking", "thinking":text, "thinkingSignature":signature},
            {"type":"text", "text":"answer", "textSignature":signature},
            {"type":"redacted", "data":signature}
        ]),
    );
    let described = check_descriptors(&row);
    let parts = &described["message"]["content"];
    assert_eq!(parts[0]["type"], "image");
    assert_eq!(parts[0]["data"]["type"], "media_ref");
    assert_eq!(parts[0]["data"]["byte_size"], 5);
    assert_eq!(
        parts[0]["data"]["sha256"],
        format!("{:x}", Sha256::digest(b"hello"))
    );
    assert_eq!(parts[1]["arguments"]["type"], "args_ref");
    assert_eq!(
        parts[1]["arguments"]["sha256"],
        format!(
            "{:x}",
            Sha256::digest(serde_json::to_vec(&row["message"]["content"][1]["arguments"]).unwrap())
        )
    );
    assert_eq!(parts[1]["id"], "call-1");
    assert_eq!(parts[1]["name"], "read");
    assert_eq!(parts[2]["thinking"]["type"], "reasoning_ref");
    assert_eq!(parts[2]["thinkingSignature"], signature);
    assert_eq!(parts[3]["textSignature"], signature);
    assert_eq!(parts[4], row["message"]["content"][4]);
    let (_, _, media) = Pi.describe(&row, false).unwrap();
    assert_eq!(media.len(), 1);
    assert_eq!(media[0].path, "$.message.content[0].data");
    assert_eq!(media[0].size, 5);
}

#[test]
fn pi_usage_with_a_missing_count_is_unreported() {
    for key in ["input", "cacheRead", "cacheWrite", "output"] {
        let mut row = usage_row();
        row["message"]["usage"].as_object_mut().unwrap().remove(key);
        let decoded = Pi.decode(&row);
        assert_eq!(
            decoded.run_facts.usage,
            StepUsage::unreported(),
            "missing {key}"
        );
    }
}

#[test]
fn pi_all_zero_usage_is_unreported() {
    let mut row = usage_row();
    row["message"]["usage"] = json!({"input":0,"cacheRead":0,"cacheWrite":0,"output":0});
    let decoded = Pi.decode(&row);
    assert_eq!(decoded.run_facts.usage, StepUsage::unreported());
}

#[test]
fn pi_complete_usage_reports_zero_cache_counts_and_model() {
    let mut row = usage_row();
    row["message"]["provider"] = json!("probe");
    row["message"]["model"] = json!("probe-model");
    let decoded = Pi.decode(&row);
    assert_eq!(decoded.run_facts.provider, "probe");
    assert_eq!(decoded.run_facts.model, "probe-model");
    assert_eq!(decoded.run_facts.usage.input_tokens, Some(11));
    assert_eq!(decoded.run_facts.usage.cached_input_tokens, Some(0));
    assert_eq!(decoded.run_facts.usage.cache_write_tokens, Some(0));
    assert_eq!(decoded.run_facts.usage.output_tokens, Some(2));
    assert_eq!(decoded.run_facts.usage.reasoning_tokens, None);
}

#[test]
fn pi_stop_reasons_and_separate_tool_results_supply_run_facts() {
    // The run facts keep Pi's own reason; the normalized one comes from the contract's
    // `pi-ai` table, where a cancel (`aborted`) is `other`, not a provider error.
    for (stop, normalized, errored) in [
        ("stop", "stop", false),
        ("toolUse", "tool_calls", false),
        ("length", "length", false),
        ("error", "error", true),
        ("aborted", "other", true),
    ] {
        let mut row = usage_row();
        row["message"]["stopReason"] = json!(stop);
        row["message"]["content"] =
            json!([{"type":"toolCall", "id":"call-1", "name":"read", "arguments":{}}]);
        let decoded = Pi.decode(&row);
        assert!(decoded.run_facts.assistant);
        assert!(decoded.run_facts.step);
        assert_eq!(decoded.run_facts.completed_step, !errored);
        assert_eq!(decoded.run_facts.errored, errored);
        assert_eq!(decoded.run_facts.finish.as_deref(), Some(stop));
        let finish = cortexkit_role_llm_runner::finish::normalize(
            Pi.finish_source().unwrap(),
            decoded.run_facts.finish.as_deref(),
            false,
        )
        .unwrap()
        .unwrap();
        assert_eq!(serde_json::to_value(finish).unwrap(), normalized);
    }
    let pending = row("assistant", json!([]));
    assert!(!Pi.decode(&pending).run_facts.step);
    assert!(!Pi.decode(&pending).run_facts.completed_step);
    for is_error in [false, true] {
        let mut result = usage_row();
        result["message"]["role"] = json!("toolResult");
        result["message"]["toolCallId"] = json!("call-1");
        result["message"]["isError"] = json!(is_error);
        let decoded = Pi.decode(&result);
        assert!(!decoded.run_facts.assistant);
        assert!(!decoded.run_facts.step);
        assert!(!decoded.run_facts.completed_step);
        assert!(!decoded.run_facts.errored);
        assert!(decoded.run_facts.finish.is_none());
        assert_eq!(decoded.run_facts.usage, StepUsage::unreported());
    }
}

#[test]
fn pi_invalid_or_missing_timestamp_has_no_mid() {
    for timestamp in [
        None,
        Some(json!("bad")),
        Some(json!(42)),
        Some(json!("1960-01-01T00:00:00Z")),
    ] {
        let mut row = usage_row();
        if let Some(timestamp) = timestamp {
            row["timestamp"] = timestamp;
        } else {
            row.as_object_mut().unwrap().remove("timestamp");
        }
        let decoded = Pi.decode(&row);
        assert_eq!(decoded.created, 0);
        assert!(decoded.mid.is_none());
    }
    let mut epoch = usage_row();
    epoch["timestamp"] = json!("1970-01-01T00:00:00Z");
    assert_eq!(Pi.decode(&epoch).mid, Some("pi-entry"));
    assert_eq!(Pi.decode(&epoch).created, 0);
}

#[tokio::test]
async fn pi_bad_timestamp_is_refused_as_transcript_unreadable() {
    use crate::bridge::shim_v4::{Batch, Message, WindowIngest};
    use crate::runner::{host, store, Runner};
    use std::{collections::BTreeMap, sync::Arc};

    let f = crate::runner::stand_in::fixture();
    let runner = Runner::with_hosts(
        f.store.clone(),
        crate::high_water::test_handle(&f.store),
        f.ledger.clone(),
        BTreeMap::from([("pi".to_owned(), f.host.clone() as Arc<dyn host::Host>)]),
        None,
    )
    .unwrap();
    let mut binding = crate::runner::stand_in::owner();
    binding.identity.harness = "pi".into();
    let request = json!({"method":"session.send", "params":{"prompt":"hello", "send_id":"first",
        "model":{"provider":"anthropic", "model":"claude-opus-5"}}})
    .to_string();
    runner.dispatch(&binding, request.as_bytes()).await.unwrap();
    let reference = binding.session_ref().unwrap();
    let session = runner.session(&reference).unwrap().unwrap();
    let before = runner
        .store
        .snapshot(&reference, |tx| Ok(tx.entry_catalog(&session.lineage)?.end))
        .unwrap();
    let mut row = row("user", json!("hello"));
    row["timestamp"] = json!("not-a-timestamp");
    let result = runner
        .batch(
            &reference,
            Batch {
                historical: false,
                lineage: session.lineage.clone(),
                base: None,
                messages: vec![Message {
                    mid: "pi-entry".into(),
                    live: false,
                    point_read: false,
                    tag_rendered: Some(false),
                    digest: store::transcript::digest(&row),
                    edit: None,
                    tags: vec![],
                    message: row,
                }],
                steps: vec![],
                refusal: None,
            },
        )
        .await;
    assert_eq!(result.unwrap_err(), "invalid_message");
    runner
        .store
        .snapshot(&reference, |tx| {
            assert_eq!(tx.entry_catalog(&session.lineage)?.end, before);
            assert!(tx.message_assignment("pi-entry")?.is_none());
            let (_, state) = tx.transport()?;
            assert_eq!(state["refusal"]["reason"], "transcript_unreadable");
            Ok(())
        })
        .unwrap();
}

/// A Pi assistant entry names each call by its `toolCall` block's id: the block gives
/// the tool's name and arguments. The codec gives no call a key: a Pi call's key names its
/// session and, for a call a moved session imported, the runner that minted it, which the
/// entry alone doesn't say (`call_identity::CallKeys`).
#[test]
fn a_pi_tool_call_is_found_by_its_block_id() {
    let mut entry = json!({"type": "message", "id": "e1", "message": {"role": "assistant",
        "content": [{"type": "text", "text": "Reading"},
                    {"type": "toolCall", "id": "call-1", "name": "read", "arguments": {"path": "a.txt"}}]}});
    let found = Pi.tool_call(&entry, "call-1").expect("the call is found");
    assert_eq!(found.name, "read");
    assert_eq!(found.input, json!({"path": "a.txt"}));
    assert!(found.call_key.is_none());
    assert!(Pi.tool_call(&entry, "call-2").is_none());
    entry["message"]["stopReason"] = json!("toolUse");
    let found = Pi.tool_call(&entry, "call-1").expect("the call is found");
    assert!(found.call_key.is_none());
    assert_eq!(Pi.tool_call_at(&entry, 0).unwrap().name, "read");
}
