use super::*;
use serde_json::json;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct AdmissionTagVector {
    pub(crate) name: String,
    pub(crate) raw_message: String,
    #[serde(default, deserialize_with = "present_edit_field")]
    part_index: Option<usize>,
    #[serde(default, deserialize_with = "present_edit_field")]
    number: Option<u64>,
    #[serde(default, deserialize_with = "present_edit_field")]
    edits: Option<Vec<AdmissionTagEdit>>,
    pub(crate) expected: String,
    raw_input: Option<String>,
}

fn present_edit_field<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AdmissionTagEdit {
    part_index: usize,
    number: u64,
}

impl AdmissionTagVector {
    pub(crate) fn edits(&self) -> Result<Vec<(usize, u64)>, String> {
        match (self.part_index, self.number, &self.edits) {
            (Some(index), Some(number), None) => Ok(vec![(index, number)]),
            (None, None, Some(edits)) => {
                if edits.is_empty()
                    || !edits
                        .windows(2)
                        .all(|pair| pair[0].part_index < pair[1].part_index)
                {
                    return Err(format!(
                        "{}: edits must have ascending distinct indices and not be empty",
                        self.name
                    ));
                }
                Ok(edits
                    .iter()
                    .map(|edit| (edit.part_index, edit.number))
                    .collect())
            }
            _ => Err(format!(
                "{}: expected exactly one of part_index/number or edits",
                self.name
            )),
        }
    }
}

#[test]
fn admission_vector_reader_refuses_ambiguous_unordered_and_duplicate_edits() {
    for fields in [
        json!({"edits":[{"part_index":1,"number":1},{"part_index":0,"number":2}]}),
        json!({"edits":[{"part_index":0,"number":1},{"part_index":0,"number":2}]}),
        json!({"edits":[]}),
        json!({"edits":[{"part_index":0,"number":1}],"part_index":0,"number":1}),
        json!({}),
        json!({"part_index":0}),
        json!({"part_index":0,"number":1,"edits":null}),
        json!({"part_index":null,"number":null,"edits":[{"part_index":0,"number":1}]}),
    ] {
        let mut entry = json!({"name":"invalid","raw_message":"{}","expected":"{}"});
        entry
            .as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        let result = serde_json::from_value::<AdmissionTagVector>(entry);
        assert!(
            result.is_err() || result.unwrap().edits().is_err(),
            "invalid vector accepted"
        );
    }
}

fn contains_cache_control(value: &Value) -> bool {
    match value {
        Value::Object(fields) => {
            fields.contains_key("cache_control") || fields.values().any(contains_cache_control)
        }
        Value::Array(values) => values.iter().any(contains_cache_control),
        _ => false,
    }
}

#[test]
fn admission_tag_vectors_preserve_exact_json_bytes() {
    let vectors: Vec<AdmissionTagVector> =
        serde_json::from_str(include_str!("vectors/admission-tags.json")).unwrap();
    assert!(!vectors.is_empty());
    let mut names = std::collections::HashSet::new();
    for vector in &vectors {
        assert!(
            names.insert(&vector.name),
            "duplicate vector {}",
            vector.name
        );
        let source: Value = serde_json::from_str(&vector.raw_message).unwrap();
        assert!(
            !contains_cache_control(&source),
            "{}: raw_message must be transport-free",
            vector.name
        );
        let raw = RawValue::from_string(vector.raw_message.clone()).unwrap();
        let spliced = splice_admission_tags(&raw, &vector.edits().unwrap())
            .unwrap_or_else(|error| panic!("{}: {error}", vector.name));
        assert_eq!(
            spliced.get().as_bytes(),
            vector.expected.as_bytes(),
            "{}: splice changed JSON bytes beyond the inserted tag",
            vector.name
        );
        if let Some(input) = &vector.raw_input {
            let marked: Value = serde_json::from_str(input).unwrap();
            assert!(
                contains_cache_control(&marked),
                "{}: raw_input is only for marker-strip cases",
                vector.name
            );
            assert_eq!(
                native(input).raw().get().as_bytes(),
                vector.raw_message.as_bytes(),
                "{}: transport strip changed source bytes",
                vector.name
            );
        }
    }
    println!("checked {} admission tag byte vectors", vectors.len());
}

#[test]
fn admission_tag_splice_requires_existing_string_carrier() {
    for (message, index) in [
        (r#"{"role":"user","content":"scalar"}"#, 1),
        (r#"{"role":"user","content":[]}"#, 0),
        (
            r#"{"role":"user","content":[{"type":"text","text":42}]}"#,
            0,
        ),
        (
            r#"{"role":"user","content":[{"type":"image","text":"not a carrier"}]}"#,
            0,
        ),
        (
            r#"{"role":"user","content":[{"type":"tool_result","content":[]}]}"#,
            0,
        ),
        (
            r#"{"role":"user","content":[{"type":"tool_result","content":[{"type":"text","text":null},{"type":"text","text":"later"}]}]}"#,
            0,
        ),
    ] {
        let raw = RawValue::from_string(message.to_owned()).unwrap();
        assert!(splice_admission_tag(&raw, index, 1).is_err(), "{message}");
    }
}

// Synthetic requests include deliberately noncanonical JSON spelling so a typed
// encode/decode detour cannot masquerade as preservation of signed block bytes.
const GOLDEN: &str = r#"{
  "system": [{"type":"text","text":"gateway-owned system","cache_control":{"type":"ephemeral"}}],
  "model":"synthetic-model",
  "messages": [
    { "content" : "scalar \\n text", "role" : "user", "extra": {"keep":true} },
    {"role":"assistant", "content":[
      { "signature" : "sig\\/a\u0042", "provider_extra": {"opaque":9}, "thinking" : "think\u0069ng\\n", "type" : "thinking" },
      {"data":"redacted\\/blob", "type" : "redacted_thinking", "extra": [3,2,1]},
      {"type":"text", "text":"answer"},
      {"input":{"path":"fake.png","cache_control":{"user":"data"}},"id":"tool-1","name":"inspect","type":"tool_use"}
    ]},
    {"role":"user","content":[
      {"tool_use_id":"tool-1","type":"tool_result","content":[
        {"text":"tool output","type":"text"},
        {"type":"image","source":{"type":"base64","media_type":"image/png","data":"c3ludGhldGlj"}}
      ],"is_error":false},
      {"type":"document","source":{"type":"text","media_type":"text/plain","data":"synthetic document"}},
      {"type":"future_block","opaque":{"cache_control":{"keep":"data"}}}
    ]},
    {"role":"system","content":"system reminder inside conversation"}
  ],
  "tools":[{"name":"inspect","input_schema":{"type":"object"}}]
}"#;

fn native(raw: &str) -> IngestMessage {
    let raw = RawValue::from_string(raw.to_owned()).unwrap();
    IngestMessage::from_raw(&raw).unwrap()
}

fn text(text: &str) -> IngestMessage {
    native(&format!(
        r#"{{"role":"user","content":[{{"type":"text","text":"{text}"}}]}}"#
    ))
}

fn cache(envelope_markers: usize) -> CacheRequest<'static> {
    CacheRequest {
        envelope_markers,
        authored_policy: None,
        requested_ttl: None,
        extended_ttl_offered: false,
    }
}

#[test]
fn cached_projection_matches_full_array_decode_and_invalidates_changed_input() {
    let head = [text("settled"), text("delta")];
    let mut tail = ingest_request(GOLDEN.as_bytes()).unwrap();
    tail.push(native(r#"{"role":"user","content":"newest scalar"}"#));
    let policy = json!({"type":"ephemeral","ttl":"1h"});
    for changed in [false, true] {
        if changed {
            tail[0] = native(
                r#"{"role":"user","content":[{"type":"text","text":"edited scalar","unknown":1e+2}]}"#,
            );
            tail.push(text("newest"));
        }
        for head_len in 0..=2 {
            for envelope_markers in 0..=4 {
                let request = || CacheRequest {
                    envelope_markers,
                    authored_policy: Some(&policy),
                    requested_ttl: Some("1h"),
                    extended_ttl_offered: changed,
                };
                let cached = render(&head[..head_len], &tail, request()).unwrap();
                let full = render_using(&head[..head_len], &tail, request(), || {
                    let messages: Vec<_> = head[..head_len]
                        .iter()
                        .chain(&tail)
                        .map(IngestMessage::raw)
                        .collect();
                    let body = serde_json::to_vec(&json!({"messages":messages}))?;
                    Ok(broca_provider::families::anthropic_decode::decode(&body)
                        .map_err(|error| CodecError(error.to_string()))?
                        .messages)
                })
                .unwrap();
                assert_eq!(cached.anchors, full.anchors);
                assert_eq!(cached.ttl_decision, full.ttl_decision);
                assert_eq!(
                    cached
                        .messages
                        .iter()
                        .map(|raw| raw.get())
                        .collect::<Vec<_>>(),
                    full.messages
                        .iter()
                        .map(|raw| raw.get())
                        .collect::<Vec<_>>()
                );
            }
        }
    }
}

fn raw_messages(body: &str) -> Vec<Box<RawValue>> {
    #[derive(Deserialize)]
    struct Request {
        messages: Vec<Box<RawValue>>,
    }
    serde_json::from_str::<Request>(body).unwrap().messages
}

fn signed(message: &RawValue) -> Vec<Box<RawValue>> {
    #[derive(Deserialize)]
    struct Message {
        content: Box<RawValue>,
    }
    let content = serde_json::from_str::<Message>(message.get())
        .unwrap()
        .content;
    if !content.get().starts_with('[') {
        return Vec::new();
    }
    serde_json::from_str::<Vec<Box<RawValue>>>(content.get())
        .unwrap()
        .into_iter()
        .filter(|block| {
            matches!(
                serde_json::from_str::<Value>(block.get()).unwrap()["type"].as_str(),
                Some("thinking" | "redacted_thinking")
            )
        })
        .collect()
}

#[test]
fn golden_native_roundtrip_is_byte_exact() {
    let original = raw_messages(GOLDEN);
    let ingest = ingest_request(GOLDEN.as_bytes()).unwrap();
    assert_eq!(ingest.len(), 4);
    assert_eq!(ingest[0].content_form(), ContentForm::Scalar);
    assert_eq!(ingest[1].content_form(), ContentForm::Blocks);
    let submitted: Vec<_> = ingest
        .iter()
        .enumerate()
        .map(|(i, message)| message.step_message(format!("ccm-{i}"), i as u64))
        .collect();
    let reply: Vec<StepMessage> =
        serde_json::from_slice(&serde_json::to_vec(&submitted).unwrap()).unwrap();
    for (i, message) in reply.iter().enumerate() {
        assert_eq!(message.ordinal, i as u64);
        assert_eq!(message.mid, format!("ccm-{i}"));
        assert_eq!(
            message.message.get().as_bytes(),
            original[i].get().as_bytes()
        );
    }
    let returned: Vec<_> = reply
        .iter()
        .map(|entry| IngestMessage::from_raw(&entry.message).unwrap())
        .collect();
    let output = render(&[], &returned, cache(4)).unwrap();
    assert!(output.anchors.is_empty());
    for (original, output) in original.iter().zip(&output.messages) {
        assert_eq!(original.get().as_bytes(), output.get().as_bytes());
    }
    // The gateway retains its request envelope instead of sending it to Magic Context.
    let wire = thalamus_core::replace_messages_array(GOLDEN.as_bytes(), &output.messages).unwrap();
    let body: Value = serde_json::from_slice(&wire).unwrap();
    assert_eq!(body["system"][0]["text"], "gateway-owned system");
    assert_eq!(body["messages"][3]["role"], "system");
    assert_eq!(body["messages"][2]["content"][0]["tool_use_id"], "tool-1");
}

#[test]
fn cache_stripping_preserves_non_cache_members() {
    let input = r#"{"role":"user","cache_control":{"message":"annotation"},"content":[{"type":"text","provider_extra":7,"text":"cache_control is text"},{"cache_control":{"type":"ephemeral"},"type":"tool_use","input":{"cache_control":true},"id":"t","name":"x"},{"type":"future","cache_control":{"keep":"opaque"},"raw":{"cache_control":4}}]}"#;
    let expected = r#"{"role":"user","cache_control":{"message":"annotation"},"content":[{"type":"text","provider_extra":7,"text":"cache_control is text"},{"type":"tool_use","input":{"cache_control":true},"id":"t","name":"x"},{"type":"future","raw":{"cache_control":4}}]}"#;
    assert_eq!(
        native(input).raw().get(),
        expected,
        "only cache_control transport members may be stripped"
    );
}

#[test]
fn cache_stripping_reaches_nested_result_and_media_blocks() {
    let input = r#"{"role":"user","content":[{"type":"tool_result","cache_control":{},"tool_use_id":"t","content":[{"type":"text","text":"output","cache_control":{}},{"type":"image","source":{"cache_control":"source data","data":"fake"},"cache_control":{}},{"type":"document","source":{"data":"fake"},"cache_control":{}},{"type":"future","cache_control":"opaque"}]}]}"#;
    let expected = r#"{"role":"user","content":[{"type":"tool_result","tool_use_id":"t","content":[{"type":"text","text":"output"},{"type":"image","source":{"cache_control":"source data","data":"fake"}},{"type":"document","source":{"data":"fake"}},{"type":"future","cache_control":"opaque"}]}]}"#;
    assert_eq!(native(input).raw().get(), expected);
}

#[test]
fn signed_thinking_spelling_is_never_reserialized() {
    let original = raw_messages(GOLDEN);
    let ingest = ingest_request(GOLDEN.as_bytes()).unwrap();
    let output = render(&[text("m0"), text("m1")], &ingest, cache(1)).unwrap();
    let before = signed(&original[1]);
    let after = signed(&output.messages[3]);
    assert_eq!(before.len(), 2);
    assert_eq!(after.len(), 2);
    for (a, b) in before.iter().zip(after) {
        assert_eq!(
            a.get().as_bytes(),
            b.get().as_bytes(),
            "signed block bytes changed"
        );
    }
    assert_eq!(output.anchors, vec![(4, 0), (0, 0), (1, 0)]);
}

#[test]
fn signed_cache_exception_removes_only_the_transport_member() {
    let input = r#"{"role":"assistant","content":[{ "signature":"sig", "cache_control":{}, "thinking" : "raw\u0061", "type":"thinking" },{"type":"redacted_thinking", "data" : "blob", "cache_control":{}}]}"#;
    let expected = r#"{"role":"assistant","content":[{ "signature":"sig", "thinking" : "raw\u0061", "type":"thinking" },{"type":"redacted_thinking", "data" : "blob"}]}"#;
    assert_eq!(native(input).raw().get(), expected);
}

#[test]
fn immutable_digest_ignores_marker_motion_but_not_ingest_edits() {
    let original = text("same");
    let marked = native(
        r#"{"role":"user","content":[{"type":"text","text":"same","cache_control":{"type":"ephemeral","ttl":"1h"}}]}"#,
    );
    assert_eq!(original.ingest_digest(), marked.ingest_digest());
    assert_ne!(original.ingest_digest(), text("edited").ingest_digest());
    assert_ne!(
        original.ingest_digest(),
        native(r#"{"role":"user","content":"same"}"#).ingest_digest()
    );
    let before = original.ingest_digest().to_owned();
    let render = render(&[], std::slice::from_ref(&original), cache(0)).unwrap();
    assert_eq!(render.anchors, vec![(0, 0)]);
    assert_eq!(original.ingest_digest(), before);
    assert!(!original.raw().get().contains("cache_control"));
    assert_eq!(
        IngestMessage::from_raw(&render.messages[0])
            .unwrap()
            .ingest_digest(),
        before
    );
}

#[test]
fn fifth_marker_is_never_rendered() {
    let head = [text("m0"), text("m1")];
    let tail = [text("tail")];
    let output = render(&head, &tail, cache(2)).unwrap();
    let count = thalamus_core::encoded_messages_cache_control_count(&output.messages).unwrap();
    assert!(2 + count <= 4, "a fifth provider marker escaped");
    assert_eq!(output.anchors, vec![(2, 0), (0, 0)]);
    assert_eq!(count, 2);
}

#[test]
fn cache_ranks_match_current_policy_for_each_budget() {
    let head = [text("m0"), text("m1")];
    let tail = [text("older"), text("newest")];
    for (existing, expected) in [
        (0, vec![(3, 0), (0, 0), (1, 0)]),
        (1, vec![(3, 0), (0, 0), (1, 0)]),
        (2, vec![(3, 0), (0, 0)]),
        (3, vec![(3, 0)]),
        (4, vec![]),
    ] {
        assert_eq!(
            render(&head, &tail, cache(existing)).unwrap().anchors,
            expected
        );
    }
    assert!(render(&head, &tail, cache(5)).is_err());
    assert!(render(&head, &tail, cache(usize::MAX)).is_err());
}

#[test]
fn opaque_markers_are_charged_and_scalar_or_media_anchors_are_excluded() {
    let scalar = native(r#"{"role":"user","content":"scalar"}"#);
    let media = native(
        r#"{"role":"user","content":[{"type":"image","source":{"type":"base64","media_type":"image/png","data":"fake"}},{"type":"tool_result","tool_use_id":"nested-call","content":[{"type":"future","cache_control":{}}]}]}"#,
    );
    let tail = [text("eligible"), scalar.clone(), media];
    let head = [text("m0"), text("m1")];
    let output = render(&head, &tail, cache(1)).unwrap();
    assert_eq!(output.anchors, vec![(4, 1), (0, 0)]);
    assert_eq!(output.messages[3].get(), scalar.raw().get());
    let last: Value = serde_json::from_str(output.messages[4].get()).unwrap();
    assert!(last["content"][0].get("cache_control").is_none());
    assert_eq!(last["content"][1]["content"][0]["cache_control"], json!({}));
    assert_eq!(
        1 + thalamus_core::encoded_messages_cache_control_count(&output.messages).unwrap(),
        4
    );
    let mut messages: Vec<Value> = output
        .messages
        .iter()
        .map(|raw| serde_json::from_str(raw.get()).unwrap())
        .collect();
    messages.insert(4, json!({"role":"assistant","content":[{"type":"tool_use","id":"nested-call","name":"read","input":{}}]}));
    let mut body = json!({"messages":messages,"system":[{"type":"text","text":"system","cache_control":{"type":"ephemeral"}}]});
    thalamus_core::validate_anthropic_outbound(&serde_json::to_vec(&body).unwrap()).unwrap();
    body["system"]
        .as_array_mut()
        .unwrap()
        .push(json!({"type":"text","text":"fifth","cache_control":{"type":"ephemeral"}}));
    assert!(
        thalamus_core::validate_anthropic_outbound(&serde_json::to_vec(&body).unwrap())
            .unwrap_err()
            .contains("5 cache_control markers")
    );
    assert_eq!(
        render(&[scalar, text("m1")], &[], cache(0))
            .unwrap()
            .anchors,
        vec![]
    );
}

#[test]
fn ttl_uses_the_gateway_decision_and_authored_policy() {
    let authored = json!({"type":"ephemeral","ttl":"1h","extra":true});
    let head = [text("m0")];
    for (requested, offered, expected_decision, expected_policy) in [
        (None, false, TtlDecision::Inherit, authored.clone()),
        (
            Some(""),
            false,
            TtlDecision::ProviderDefault,
            json!({"type":"ephemeral"}),
        ),
        (
            Some("5m"),
            false,
            TtlDecision::Authored("5m"),
            json!({"type":"ephemeral","ttl":"5m"}),
        ),
        (
            Some("1h"),
            true,
            TtlDecision::Authored("1h"),
            json!({"type":"ephemeral","ttl":"1h"}),
        ),
        (
            Some("1h"),
            false,
            TtlDecision::Rejected("extended ttl not offered by this request"),
            authored.clone(),
        ),
        (
            Some("never"),
            true,
            TtlDecision::Rejected("unrecognised ttl value"),
            authored.clone(),
        ),
    ] {
        let output = render(
            &head,
            &[],
            CacheRequest {
                envelope_markers: 0,
                authored_policy: Some(&authored),
                requested_ttl: requested,
                extended_ttl_offered: offered,
            },
        )
        .unwrap();
        assert_eq!(output.ttl_decision, expected_decision);
        let value: Value = serde_json::from_str(output.messages[0].get()).unwrap();
        assert_eq!(value["content"][0]["cache_control"], expected_policy);
    }
    assert!(render(
        &head,
        &[],
        CacheRequest {
            authored_policy: Some(&json!(3)),
            ..cache(0)
        }
    )
    .is_err());
}

#[test]
fn replacement_cannot_reauthor_thinking_before_or_after_a_cut() {
    let ingest = ingest_request(GOLDEN.as_bytes()).unwrap();
    assert!(render(&ingest[1..2], &[], cache(0)).is_err());
    let before_signed = render(
        &[text("replacement before signed run")],
        &ingest[1..],
        cache(1),
    )
    .unwrap();
    assert_eq!(
        signed(&before_signed.messages[1])[0].get(),
        signed(ingest[1].raw())[0].get()
    );
    let after_signed = render(
        &[text("replacement covers signed run")],
        &ingest[2..],
        cache(1),
    )
    .unwrap();
    assert!(after_signed
        .messages
        .iter()
        .all(|message| signed(message).is_empty()));
    let redacted =
        native(r#"{"role":"assistant","content":[{"type":"redacted_thinking","data":"fake"}]}"#);
    assert!(render(&[redacted], &[], cache(0)).is_err());
}

#[test]
fn ambiguous_or_non_native_shapes_are_rejected() {
    for input in [
        r#"{"messages":[],"messages":[]}"#,
        r#"{"messages":[{"role":"user","content":"a","content":"b"}]}"#,
        r#"{"messages":[{"role":"tool","content":"a"}]}"#,
        r#"{"messages":[{"role":"user","content":{}}]}"#,
        r#"{"messages":[{"role":"user","content":[{"type":"text","text":"a","cache_control":{},"cache_control":{}}]}]}"#,
    ] {
        assert!(
            ingest_request(input.as_bytes()).is_err(),
            "accepted {input}"
        );
    }
    let escaped =
        native(r#"{"role":"user","content":[{"type":"text","text":"a","\u0063ache_control":{}}]}"#);
    assert_eq!(escaped.raw().get(), text("a").raw().get());
}

#[test]
fn edited_text_does_not_reconstruct_neighboring_signed_blocks() {
    let source = raw_messages(GOLDEN);
    let edited = native(
        &source[1]
            .get()
            .replace("\"text\":\"answer\"", "\"text\":\"edited answer\""),
    );
    let output = render(&[], &[edited], cache(4)).unwrap();
    let before = signed(&source[1]);
    let after = signed(&output.messages[0]);
    for (a, b) in before.iter().zip(after) {
        assert_eq!(a.get().as_bytes(), b.get().as_bytes());
    }
    assert!(output.messages[0].get().contains("edited answer"));
}

#[test]
fn opaque_and_malformed_blocks_retain_raw_spelling() {
    let raw = r#"{"role":"user","content":[ {"type":42,"cache_control":"opaque"}, {"future":true,"cache_control":"data"}, null ]}"#;
    let expected = r#"{"role":"user","content":[ {"type":42}, {"future":true}, null ]}"#;
    assert_eq!(native(raw).raw().get(), expected);
}
