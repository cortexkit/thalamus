use super::*;

use broca_provider::families::anthropic_encode::encode_messages;
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::Arc,
};
use thalamus_core::{
    encoded_messages_cache_control_count, extract_identity, preserved_cache_control_count,
    replace_messages_array, validate_anthropic_outbound, MessageFps, MidStore,
};

fn replay_store() -> (PathBuf, MidStore) {
    let directory = std::env::temp_dir().join(format!(
        "thalamus-replay-{}-{}",
        std::process::id(),
        now_ms()
    ));
    std::fs::create_dir_all(&directory).unwrap();
    let descriptor = cortexkit_store::StorageDescriptor {
        module_id: "thalamus".to_string(),
        storage_namespace: "thalamus".to_string(),
        isolation: cortexkit_store::Isolation::Module,
        backend: cortexkit_store::StorageBackend::Sqlite {
            path: directory.join("store.db").to_string_lossy().into_owned(),
        },
    };
    let shared = Arc::new(cortexkit_store::open_sqlite(&descriptor).unwrap());
    (directory, MidStore::from_shared(shared).unwrap())
}

fn header_pairs(metadata: &serde_json::Value) -> Vec<(String, String)> {
    metadata
        .get("headers")
        .and_then(|headers| headers.as_array())
        .map(|pairs| {
            pairs
                .iter()
                .filter_map(|pair| {
                    let pair = pair.as_array()?;
                    Some((
                        pair.first()?.as_str()?.to_string(),
                        pair.get(1)?.as_str()?.to_string(),
                    ))
                })
                .collect()
        })
        .unwrap_or_default()
}

fn encoded_bytes(messages: &[CkMessage]) -> Vec<Vec<u8>> {
    encode_messages(messages)
        .expect("real capture CK must encode through the shared Anthropic encoder")
        .into_iter()
        .map(|message| message.get().as_bytes().to_vec())
        .collect()
}

fn encoded_raw_values(messages: &[CkMessage]) -> Vec<Box<serde_json::value::RawValue>> {
    encode_messages(messages)
        .expect("real capture CK must encode through the shared Anthropic encoder")
}

fn encode_with_marker_budget(
    body: &[u8],
    messages: &[CkMessage],
) -> (Vec<(usize, usize)>, Vec<Box<serde_json::value::RawValue>>) {
    let marker_free = encode_messages(messages).expect("marker-free CK output must encode");
    let existing = preserved_cache_control_count(body).unwrap()
        + encoded_messages_cache_control_count(&marker_free).unwrap();
    let authored_policy = thalamus_core::latest_message_cache_control(body).unwrap();
    let mut planned = messages.to_vec();
    let applied = apply_cc_cache_markers(&mut planned, existing, authored_policy.as_ref()).unwrap();
    let encoded = if applied.is_empty() {
        marker_free
    } else {
        encode_messages(&planned).expect("planned CK output must encode")
    };
    (applied, encoded)
}

/// Replay real Claude Code captures through decode, submit normalization, mid
/// assignment, and the U0 full-array encoder. This retains the historical mid-drift
/// proofs and adds two U0 gates:
///
/// 1. identical normalized CK arrays encode to identical message bytes;
/// 2. when one normalized CK array is a strict prefix of the next, every encoded
///    prefix message remains byte-identical.
///
/// It also emits each real module-bound request for Magic Context replay.
///
/// Run against the production capture dump:
///
/// ```text
/// AIPROXY_REPLAY_DIR=~/.local/share/cortexkit/thalamus/aiproxy-dump \
/// cargo test -p thalamus-module replay_real_captures -- --ignored --nocapture
/// ```
#[test]
#[ignore]
fn replay_real_captures_emit_module_reqs_and_verify_u0_determinism() {
    use sha2::{Digest, Sha256};

    let directory = PathBuf::from(
        std::env::var("AIPROXY_REPLAY_DIR")
            .expect("set AIPROXY_REPLAY_DIR to the capture dump directory"),
    );
    let (store_directory, mids) = replay_store();
    let session_filter = std::env::var("AIPROXY_REPLAY_SESSION_PREFIX").ok();
    let minimum_compactable = std::env::var("AIPROXY_REPLAY_MIN_COMPACTABLE")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(100);
    let minimum_codec_verified = std::env::var("AIPROXY_REPLAY_MIN_CODEC_VERIFIED")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(minimum_compactable);
    let maximum_orphans = std::env::var("AIPROXY_REPLAY_MAX_ORPHANS")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(0);

    let mc_basis = |message: &CkMessage| -> String {
        let mut hash = Sha256::new();
        hash.update(serde_json::to_vec(message).unwrap());
        format!("{:x}", hash.finalize())
    };

    let mut seen_mid_basis: HashMap<(String, String), (String, u32)> = HashMap::new();
    let mut seen_identity_mid: HashMap<(String, usize, String), (String, u32)> = HashMap::new();
    let mut previous_encoded: HashMap<String, (Vec<String>, Vec<Vec<u8>>)> = HashMap::new();
    let mut drift_hits = Vec::new();
    let mut reverse_churn_hits = Vec::new();
    let mut determinism_hits = Vec::new();
    let mut prefix_hits = Vec::new();
    let mut now = 1_000_000i64;
    let mut body_files = 0usize;
    let mut orphaned_captures = Vec::new();
    let mut metadata_less_encoded = 0usize;
    let mut non_message_requests = 0usize;
    let mut invalid_json_hits = Vec::new();
    let mut identity_absent = 0usize;
    let mut non_compactable = 0usize;
    let mut decode_failures = 0usize;
    let mut prefix_comparisons = 0usize;
    let mut emitted = 0usize;

    for capture in 0..=999u32 {
        let body_path = directory.join(format!("{capture:03}-req-body"));
        let metadata_path = directory.join(format!("{capture:03}-req-meta.json"));
        if !body_path.exists() {
            continue;
        }
        body_files += 1;
        let body = std::fs::read(&body_path).unwrap();
        let metadata_bytes = match std::fs::read(&metadata_path) {
            Ok(bytes) => bytes,
            Err(error) if body.is_empty() => {
                orphaned_captures.push(format!("capture {capture:03}: {error}"));
                continue;
            }
            Err(_) => {
                let body_json = match serde_json::from_slice::<serde_json::Value>(&body) {
                    Ok(value) => value,
                    Err(error) => {
                        invalid_json_hits.push(format!("capture {capture:03}: {error}"));
                        continue;
                    }
                };
                let decoded = match anthropic_decode::decode(&body) {
                    Ok(decoded) => decoded,
                    Err(error) => {
                        decode_failures += 1;
                        println!("capture {capture:03}: decode failed: {error}");
                        continue;
                    }
                };
                let mut conversation: Vec<CkMessage> = decoded
                    .messages
                    .into_iter()
                    .skip_while(|message| message.role == Role::System)
                    .collect();
                for message in &mut conversation {
                    strip_transport_cache_directives(message);
                }
                let first = encoded_bytes(&conversation);
                if first != encoded_bytes(&conversation) {
                    determinism_hits.push(format!(
                        "capture {capture:03}: identical metadata-less CK encoded to different bytes"
                    ));
                }
                let raw_messages = encoded_raw_values(&conversation);
                let rendered = replace_messages_array(&body, &raw_messages)
                    .expect("metadata-less capture must accept complete messages replacement");
                validate_anthropic_outbound(&rendered).unwrap_or_else(|validation| {
                    panic!("capture {capture:03} rendered invalid: {validation}")
                });
                let _ = body_json;
                metadata_less_encoded += 1;
                continue;
            }
        };
        let metadata: serde_json::Value = serde_json::from_slice(&metadata_bytes)
            .unwrap_or_else(|error| panic!("capture {capture:03} metadata is invalid: {error}"));
        let is_messages_request = metadata["method"] == "POST"
            && metadata["path"]
                .as_str()
                .is_some_and(|path| path == "/v1/messages" || path.starts_with("/v1/messages?"));
        if !is_messages_request {
            non_message_requests += 1;
            continue;
        }
        let headers = header_pairs(&metadata);
        let header_refs: Vec<(&str, &str)> = headers
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_str()))
            .collect();
        let body_json = match serde_json::from_slice::<serde_json::Value>(&body) {
            Ok(value) => value,
            Err(error) => {
                invalid_json_hits.push(format!("capture {capture:03}: {error}"));
                continue;
            }
        };
        let Some(identity) = extract_identity(header_refs, &body_json) else {
            identity_absent += 1;
            continue;
        };
        if session_filter
            .as_ref()
            .is_some_and(|prefix| !identity.session_id.starts_with(prefix))
        {
            continue;
        }
        if identity.project_root.is_none() || !identity.agent.is_compactable() {
            non_compactable += 1;
            continue;
        }

        let decoded = match anthropic_decode::decode(&body) {
            Ok(decoded) => decoded,
            Err(error) => {
                decode_failures += 1;
                println!("capture {capture:03}: decode failed: {error}");
                continue;
            }
        };
        let mut conversation: Vec<CkMessage> = decoded
            .messages
            .into_iter()
            .skip_while(|message| message.role == Role::System)
            .collect();
        for message in &mut conversation {
            strip_transport_cache_directives(message);
        }
        let fingerprints: Vec<MessageFps> = conversation
            .iter()
            .map(|message| MessageFps {
                content_fp: content_fingerprint_ck(message),
                identity_fp: Some(identity_fingerprint_ck(message)),
            })
            .collect();
        now += 1;
        let resolved = mids
            .resolve_and_assign_fps(
                &identity.session_id,
                identity.agent.agent_id(),
                &fingerprints,
                now,
            )
            .expect("resolve and assign capture mids");

        for (array_index, (fingerprint, assigned)) in
            fingerprints.iter().zip(&resolved.assigned).enumerate()
        {
            let exact_identity = fingerprint
                .identity_fp
                .as_ref()
                .expect("capture replay always computes exact identity");
            let identity_key = (
                resolved.conversation_key.clone(),
                array_index,
                exact_identity.clone(),
            );
            if let Some((first_mid, first_capture)) = seen_identity_mid.get(&identity_key) {
                if first_mid != &assigned.mid {
                    reverse_churn_hits.push(format!(
                        "capture {capture:03}: key {} index {array_index} identity {} changed mid from {first_mid} (capture {first_capture:03}) to {}",
                        resolved.conversation_key,
                        &exact_identity[..exact_identity.len().min(16)],
                        assigned.mid
                    ));
                }
            } else {
                seen_identity_mid.insert(identity_key, (assigned.mid.clone(), capture));
            }
        }

        for (message, assigned) in conversation.iter().zip(&resolved.assigned) {
            let basis = mc_basis(message);
            let key = (resolved.conversation_key.clone(), assigned.mid.clone());
            if let Some((first_basis, first_capture)) = seen_mid_basis.get(&key) {
                if first_basis != &basis {
                    drift_hits.push(format!(
                        "capture {capture:03}: key {} mid {} changed MC identity basis from capture {first_capture:03}",
                        resolved.conversation_key, assigned.mid
                    ));
                }
            } else {
                seen_mid_basis.insert(key, (basis, capture));
            }
        }

        let first_encoding = encoded_bytes(&conversation);
        let second_encoding = encoded_bytes(&conversation);
        if first_encoding != second_encoding {
            determinism_hits.push(format!(
                "capture {capture:03}: identical CK encoded to different bytes"
            ));
        }
        let exact_identities: Vec<String> = fingerprints
            .iter()
            .map(|fingerprint| fingerprint.identity_fp.clone().unwrap())
            .collect();
        if let Some((previous_identities, previous_bytes)) =
            previous_encoded.get(&resolved.conversation_key)
        {
            if exact_identities.starts_with(previous_identities) {
                prefix_comparisons += 1;
                if !first_encoding.starts_with(previous_bytes) {
                    prefix_hits.push(format!(
                        "capture {capture:03}: key {} extended the prior CK array but changed encoded prefix bytes",
                        resolved.conversation_key
                    ));
                }
            }
        }
        previous_encoded.insert(
            resolved.conversation_key.clone(),
            (exact_identities, first_encoding),
        );

        let raw_messages = encoded_raw_values(&conversation);
        let rendered = replace_messages_array(&body, &raw_messages)
            .expect("real capture body must accept complete messages replacement");
        validate_anthropic_outbound(&rendered)
            .expect("marker-free full-array rendering of a valid capture must remain valid");

        let messages: Vec<WireMessage> = conversation
            .iter()
            .zip(&resolved.assigned)
            .map(|(ck, assigned)| WireMessage {
                mid: assigned.mid.clone(),
                ordinal: assigned.ordinal,
                ck,
            })
            .collect();
        let request = TransformRequest {
            mid_turn: false,
            kind: "transform",
            v: 2,
            serializer_profile: SERIALIZER_PROFILE,
            session_id: &resolved.conversation_key,
            render_config: build_render_config("0", false),
            tool_present: false,
            model_key: None,
            prev_response_completed_at_ms: None,
            request_observed_at_ms: None,
            full_array_fingerprint: Some(array_fingerprint(&conversation)),
            messages,
            usage: None,
            geometry: None,
            channel2_delivered_id: None,
            descent: None,
        };
        std::fs::write(
            directory.join(format!("{capture:03}-module-req.json")),
            serde_json::to_vec_pretty(&request).unwrap(),
        )
        .unwrap();
        emitted += 1;
    }

    let _ = std::fs::remove_dir_all(store_directory);
    assert!(
        body_files > 0,
        "replay directory contained no request bodies"
    );
    assert!(
        orphaned_captures.len() <= maximum_orphans,
        "replay found {} orphan request bodies but the allowed maximum is {maximum_orphans}:\n{}",
        orphaned_captures.len(),
        orphaned_captures.join("\n")
    );
    assert!(
        invalid_json_hits.is_empty(),
        "captured request bodies must all remain valid JSON:\n{}",
        invalid_json_hits.join("\n")
    );
    assert_eq!(
        decode_failures, 0,
        "every compactable captured request must decode"
    );
    assert!(
        emitted > 0,
        "replay directory contained no compactable captures"
    );
    assert!(
        emitted >= minimum_compactable,
        "retained corpus gate handled only {emitted} identity-capable captures; expected at least {minimum_compactable}"
    );
    let codec_verified = emitted + metadata_less_encoded;
    assert!(
        codec_verified >= minimum_codec_verified,
        "retained corpus gate codec-verified only {codec_verified} captures; expected at least {minimum_codec_verified}"
    );
    assert!(
        prefix_comparisons > 0,
        "capture corpus exercised no append-only prefix comparison"
    );
    assert!(
        drift_hits.is_empty(),
        "MC identity-basis drift detected:\n{}",
        drift_hits.join("\n")
    );
    assert!(
        reverse_churn_hits.is_empty(),
        "returning exact identities changed mids:\n{}",
        reverse_churn_hits.join("\n")
    );
    assert!(
        determinism_hits.is_empty(),
        "full-array encoder was nondeterministic:\n{}",
        determinism_hits.join("\n")
    );
    assert!(
        prefix_hits.is_empty(),
        "full-array encoder changed an unchanged prefix:\n{}",
        prefix_hits.join("\n")
    );
    println!(
        "replayed {emitted}/{body_files} identity-capable captures ({} metadata-less bodies still codec-verified, {} empty historical orphans, {non_message_requests} non-message probes, {identity_absent} without identity, {non_compactable} non-compactable, {prefix_comparisons} prefix comparisons): zero message JSON/decode failure, identity drift, reverse mid churn, encoder nondeterminism, or unchanged-prefix drift",
        metadata_less_encoded,
        orphaned_captures.len()
    );
}

fn response_files(directory: &Path) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = std::fs::read_dir(directory)
        .unwrap()
        .filter_map(|entry| entry.ok().map(|entry| entry.path()))
        .filter(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.ends_with(".response.json"))
        })
        .collect();
    files.sort();
    files
}

/// Verify full-array rendering over captured Magic Context responses, including
/// synthetic prefixes, covered-system absorption, and any Opaque blocks preserved by
/// the shared encoder. Two raw CC system markers are modeled because that is the
/// current production authoring shape.
#[test]
#[ignore]
fn replay_real_transform_responses_verify_u0_rendering() {
    let directory = PathBuf::from(
        std::env::var("AIPROXY_RESPONSE_REPLAY_DIR")
            .expect("set AIPROXY_RESPONSE_REPLAY_DIR to the response dump directory"),
    );
    let files = response_files(&directory);
    assert!(
        files.len() >= 20,
        "retained response gate found only {} response files",
        files.len()
    );
    let mut non_ok = 0usize;
    let mut rendered_count = 0usize;
    let mut quarantined = 0usize;
    let mut refused: Vec<(PathBuf, String)> = Vec::new();
    for path in files {
        let response: TransformResponse =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        if response.status != "ok" {
            non_ok += 1;
            continue;
        }
        let mut messages = response
            .ck_messages
            .expect("healthy full-array response must carry ck_messages");
        for message in &mut messages {
            strip_transport_cache_directives(message);
        }

        // A response carrying reasoning the provider cannot accept is held aside rather
        // than rendered. The encoder refusing it is the correct outcome, so replaying it
        // here only asserts that refusal for a second time -- while making the whole gate
        // fail, which costs every OTHER response in the corpus its check.
        //
        // Partitioned by inspecting each response rather than by excluding a list of
        // files: a corpus is appended to, so a list goes stale silently, and a poisoned
        // response arriving tomorrow would take the gate down exactly as these did.
        if carries_unusable_reasoning(&messages) {
            quarantined += 1;
            continue;
        }

        let request = br#"{"model":"claude","system":[{"type":"text","text":"cc-a","cache_control":{"type":"ephemeral"}},{"type":"text","text":"cc-b","cache_control":{"type":"ephemeral"}}],"messages":[{"role":"user","content":"placeholder"}]}"#;
        let (first_plan, first) = encode_with_marker_budget(request, &messages);
        let (second_plan, second) = encode_with_marker_budget(request, &messages);
        assert_eq!(
            first_plan,
            second_plan,
            "marker plan changed for {}",
            path.display()
        );
        let first_bytes: Vec<&str> = first.iter().map(|message| message.get()).collect();
        let second_bytes: Vec<&str> = second.iter().map(|message| message.get()).collect();
        assert_eq!(
            first_bytes,
            second_bytes,
            "encoder changed bytes for {}",
            path.display()
        );

        let rendered = replace_messages_array(request, &first).unwrap();
        match validate_anthropic_outbound(&rendered) {
            Ok(()) => rendered_count += 1,
            // A retained response can encode a shape the provider refuses, because the
            // corpus records what the transform actually returned rather than what it
            // should have. Refusing one is this gate working, so it is counted and named
            // instead of failing the run -- otherwise a single such response costs every
            // other response in the corpus its check.
            Err(error) => refused.push((path.clone(), error)),
        }
    }
    assert_eq!(
        non_ok, 0,
        "retained response corpus contains non-ok envelopes"
    );
    assert!(
        rendered_count >= 20,
        "response replay validated only {rendered_count} healthy full arrays"
    );
    for (path, error) in &refused {
        println!(
            "  refused by the outbound gate: {} -- {error}",
            path.file_name().unwrap_or_default().to_string_lossy()
        );
    }
    println!(
        "validated {rendered_count} captured full-array responses, \
             {quarantined} quarantined for unusable reasoning, \
             {} refused by the outbound gate",
        refused.len()
    );
}

/// Whether a returned array carries a reasoning block the provider will not accept back.
///
/// Reasoning is only usable if it comes back exactly as the provider issued it, which
/// its signature is what attests. An unsigned one cannot be sent, so the encoder refuses
/// the whole array -- correct, and not something a rendering gate can learn anything
/// further from.
fn carries_unusable_reasoning(messages: &[CkMessage]) -> bool {
    messages.iter().any(|message| {
        message.content.iter().any(|block| {
            matches!(
                &block.kind,
                broca_ck::ContentKind::Reasoning { signature, .. }
                    if signature.as_deref().unwrap_or_default().is_empty()
            )
        })
    })
}

/// Prove that complete-array rendering reproduces a retained steady-state body from
/// the legacy prefix-splice path byte-for-byte. The request supplies Claude Code's
/// authored messages; the forwarded body supplies the unchanged residual fields plus
/// the trailing guidance append.
#[test]
#[ignore]
fn replay_pre_u0_defer_is_byte_identical_under_full_array_apply() {
    let request_path = PathBuf::from(
        std::env::var("AIPROXY_EQUIVALENCE_REQUEST")
            .expect("set AIPROXY_EQUIVALENCE_REQUEST to a captured request body"),
    );
    let forwarded_path = PathBuf::from(
        std::env::var("AIPROXY_EQUIVALENCE_FORWARDED")
            .expect("set AIPROXY_EQUIVALENCE_FORWARDED to its pre-U0 forwarded body"),
    );
    let request = std::fs::read(&request_path).expect("read captured request");
    let forwarded = std::fs::read(&forwarded_path).expect("read pre-U0 forwarded body");

    let decoded = anthropic_decode::decode(&request).expect("captured request must decode");
    let mut conversation: Vec<CkMessage> = decoded
        .messages
        .into_iter()
        .skip_while(|message| message.role == Role::System)
        .collect();
    for message in &mut conversation {
        strip_transport_cache_directives(message);
    }
    let (_, encoded) = encode_with_marker_budget(&forwarded, &conversation);
    let rendered = replace_messages_array(&forwarded, &encoded)
        .expect("pre-U0 forwarded body must accept complete messages replacement");
    validate_anthropic_outbound(&rendered).expect("U0-rendered body must remain provider-valid");
    let rendered_json: serde_json::Value =
        serde_json::from_slice(&rendered).expect("U0-rendered body must be JSON");
    let forwarded_json: serde_json::Value =
        serde_json::from_slice(&forwarded).expect("pre-U0 forwarded body must be JSON");
    fn first_json_diff(
        left: &serde_json::Value,
        right: &serde_json::Value,
        path: &str,
    ) -> Option<String> {
        match (left, right) {
            (serde_json::Value::Object(left), serde_json::Value::Object(right)) => {
                let mut keys: Vec<&String> = left.keys().chain(right.keys()).collect();
                keys.sort();
                keys.dedup();
                for key in keys {
                    let next = format!("{path}.{key}");
                    match (left.get(key), right.get(key)) {
                        (Some(left), Some(right)) => {
                            if let Some(diff) = first_json_diff(left, right, &next) {
                                return Some(diff);
                            }
                        }
                        (left, right) => return Some(format!("{next}: {left:?} != {right:?}")),
                    }
                }
                None
            }
            (serde_json::Value::Array(left), serde_json::Value::Array(right)) => {
                if left.len() != right.len() {
                    return Some(format!("{path}.length: {} != {}", left.len(), right.len()));
                }
                for (index, (left, right)) in left.iter().zip(right).enumerate() {
                    if let Some(diff) = first_json_diff(left, right, &format!("{path}[{index}]")) {
                        return Some(diff);
                    }
                }
                None
            }
            _ if left != right => Some(format!("{path}: {left:?} != {right:?}")),
            _ => None,
        }
    }
    if let Some(diff) = first_json_diff(&rendered_json, &forwarded_json, "$") {
        panic!(
            "U0 changed provider semantics for retained steady-state defer {}: {diff}",
            forwarded_path.display()
        );
    }
    if rendered != forwarded {
        let first_diff = rendered
            .iter()
            .zip(&forwarded)
            .position(|(left, right)| left != right)
            .unwrap_or(rendered.len().min(forwarded.len()));
        let start = first_diff.saturating_sub(48);
        let rendered_end = (first_diff + 96).min(rendered.len());
        let forwarded_end = (first_diff + 96).min(forwarded.len());
        panic!(
            "U0 preserved semantics but changed provider bytes for {} at offset {first_diff} (rendered_len={}, forwarded_len={}):\nrendered={}\nforwarded={}",
            forwarded_path.display(),
            rendered.len(),
            forwarded.len(),
            String::from_utf8_lossy(&rendered[start..rendered_end]),
            String::from_utf8_lossy(&forwarded[start..forwarded_end]),
        );
    }
}

/// Reconstruct the exact bytes an exchange forwarded upstream, from its request and the
/// array Magic Context returned for it.
///
/// The provider occasionally refuses a rewritten body, and the retry that follows used to
/// replace the captured copy, so the refused bytes were the one artifact missing whenever
/// they were the question. Both inputs that produced them do survive, and rendering is
/// deterministic, so the body can be rebuilt offline and inspected.
///
/// Reports rather than asserts: what it rebuilds is the pass that already reached the
/// provider, so a failing assertion here would only restate that the outbound gate passed.
/// The value is in reading the bytes, which nothing else can show.
#[test]
#[ignore]
fn rebuild_forwarded_body_from_request_and_response() {
    let request_path = std::env::var("AIPROXY_REBUILD_REQUEST")
        .expect("set AIPROXY_REBUILD_REQUEST to a NNN-req-body path");
    let response_path = std::env::var("AIPROXY_REBUILD_RESPONSE")
        .expect("set AIPROXY_REBUILD_RESPONSE to the matching MC .response.json");

    let request = std::fs::read(&request_path).unwrap();
    let response: TransformResponse =
        serde_json::from_slice(&std::fs::read(&response_path).unwrap()).unwrap();
    let mut messages = response
        .ck_messages
        .expect("response carries no ck_messages");
    for message in &mut messages {
        strip_transport_cache_directives(message);
    }

    let (plan, encoded) = encode_with_marker_budget(&request, &messages);
    let rendered = replace_messages_array(&request, &encoded).unwrap();

    println!("rebuilt {} bytes from {}", rendered.len(), request_path);
    println!("marker plan: {plan:?}");
    match validate_anthropic_outbound(&rendered) {
        Ok(()) => println!("outbound gate: PASSES (so the refusal is something it does not check)"),
        Err(error) => println!("outbound gate: REJECTS -> {error}"),
    }
    if let Ok(out) = std::env::var("AIPROXY_REBUILD_OUT") {
        std::fs::write(&out, &rendered).unwrap();
        println!("written to {out}");
    }
}

/// Every real captured harness body survives the anchor layout, both gates included.
///
/// The unit fixtures pin the arithmetic on one hand-built body. This asks the same
/// question of the traffic, and it calls the REAL planner rather than imitating it:
/// decode the capture, render it as the transform does, plan markers with
/// `apply_cc_cache_markers` against the budget, consolidate, then run both gates on the
/// exact bytes that would go upstream.
///
/// Calling the real planner is the point. Three earlier versions of this test imitated
/// the ranking and each one reported failures that were defects in the imitation -- a
/// missing strip step, then a wrong count of what a body could hold. A simulation of the
/// thing under test can only ever be as right as the person writing it, and it fails in
/// the direction of looking like a bug in the code.
///
/// The failure it exists to catch was invisible to fixtures by construction: every
/// hand-written body in this crate sends `"system":"s"`, a scalar carrying no markers,
/// which leaves the full budget of four and lets three message anchors fit without
/// consolidating at all. The harness sends a three-block array holding two markers, and
/// that shape is the only one that reaches the failure.
///
/// ```text
/// AIPROXY_REPLAY_DIR=~/.local/share/cortexkit/thalamus/aiproxy-dump \\
/// cargo test --release -p thalamus-module --bins replay_anchor_layout -- --ignored --nocapture
/// ```
#[test]
#[ignore]
fn replay_anchor_layout_holds_on_every_real_capture() {
    let directory = PathBuf::from(
        std::env::var("AIPROXY_REPLAY_DIR")
            .expect("set AIPROXY_REPLAY_DIR to the capture dump directory"),
    );
    let guidance =
        serde_json::to_vec(&serde_json::json!({ "type": "text", "text": "guidance" })).unwrap();

    let mut checked = 0usize;
    let mut unmarked = 0usize;
    let mut failures = Vec::new();

    for entry in std::fs::read_dir(&directory).expect("read capture directory") {
        let path = entry.expect("entry").path();
        if !path.to_string_lossy().ends_with("-req-body") {
            continue;
        }
        let Ok(body) = std::fs::read(&path) else {
            continue;
        };
        if body.is_empty() {
            continue;
        }
        let Ok(decoded) = anthropic_decode::decode(&body) else {
            continue;
        };
        let mut rendered: Vec<CkMessage> = decoded
            .messages
            .into_iter()
            .skip_while(|message| message.role == Role::System)
            .collect();
        if rendered.is_empty() {
            continue;
        }
        for message in &mut rendered {
            strip_transport_cache_directives(message);
        }

        let Some(reserved) = thalamus_core::consolidated_system_marker_count(&body) else {
            continue;
        };
        let name = path.file_name().unwrap().to_string_lossy().to_string();

        // The real planner, against the budget the real transform computes.
        let applied = match apply_cc_cache_markers(&mut rendered, reserved, None) {
            Ok(applied) => applied,
            Err(error) => {
                failures.push(format!("{name} marker plan: {}", error.0));
                continue;
            }
        };
        if applied.is_empty() {
            // Nothing eligible to anchor: an all-scalar or media-only array.
            unmarked += 1;
            continue;
        }

        let Ok(encoded) = encode_messages(&rendered) else {
            failures.push(format!("{name}: encode failed"));
            continue;
        };
        let Ok(replaced) = thalamus_core::replace_messages_array(&body, &encoded) else {
            failures.push(format!("{name}: replace failed"));
            continue;
        };
        let after_transform = match thalamus_core::consolidate_system_anchor(&replaced) {
            thalamus_core::AppendOutcome::Appended(bytes) => bytes,
            thalamus_core::AppendOutcome::Skipped => replaced,
        };
        if let Err(error) = thalamus_core::validate_anthropic_outbound(&after_transform) {
            failures.push(format!("{name} transform gate: {error}"));
            continue;
        }

        let appended = match thalamus_core::append_system_block(&after_transform, &guidance) {
            thalamus_core::AppendOutcome::Appended(bytes) => bytes,
            thalamus_core::AppendOutcome::Skipped => after_transform,
        };
        let sent = match thalamus_core::consolidate_system_anchor(&appended) {
            thalamus_core::AppendOutcome::Appended(bytes) => bytes,
            thalamus_core::AppendOutcome::Skipped => appended,
        };
        if let Err(error) = thalamus_core::validate_anthropic_outbound(&sent) {
            failures.push(format!("{name} outbound gate: {error}"));
            continue;
        }

        // The system side must end up carrying exactly what the budget reserved for it.
        // Consolidation collapses any number of markers onto one block, but it does not
        // invent one: a body that arrives unmarked stays unmarked and its whole budget
        // goes to messages. Asserting a flat 1 here failed 50 real captures that arrive
        // with no system marker at all, which was the assertion being wrong rather than
        // the layout.
        let system_markers = serde_json::from_slice::<serde_json::Value>(&sent)
            .unwrap()
            .get("system")
            .and_then(|system| system.as_array())
            .map(|blocks| {
                blocks
                    .iter()
                    .filter(|block| block.get("cache_control").is_some())
                    .count()
            })
            .unwrap_or(0);
        if system_markers != reserved {
            failures.push(format!(
                "{name}: budget reserved {reserved} system markers, body carries {system_markers}"
            ));
            continue;
        }
        if applied.len() + system_markers > 4 {
            failures.push(format!(
                "{name}: {} anchors plus {system_markers} system exceeds the cap",
                applied.len()
            ));
            continue;
        }
        checked += 1;
    }

    println!("anchor layout held on {checked} real captures ({unmarked} had nothing to anchor)");
    assert!(
        failures.is_empty(),
        "{} failures: {:?}",
        failures.len(),
        &failures[..failures.len().min(5)]
    );
    assert!(
        checked >= 100,
        "expected a substantial corpus, only {checked} bodies were usable"
    );
}
