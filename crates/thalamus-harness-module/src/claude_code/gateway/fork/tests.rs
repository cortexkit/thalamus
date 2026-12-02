use super::*;

const BASE: &str = r#"{"model":"claude-haiku-5-5","max_tokens":32000,"messages":[{"role":"user","content":[{"type":"text","text":"hi","cache_control":{"type":"ephemeral"}}]}],"system":[{"type":"text","text":"sys"}],"tools":[],"stream":true}"#;

/// The end of the base's last message, where a fork's messages go.
fn last_message_end(body: &[u8]) -> usize {
    let root = scan::root(body).unwrap();
    let members = scan::object(body, &root).unwrap();
    let messages = scan::member(&members, "messages").unwrap();
    scan::array(body, &messages.value)
        .unwrap()
        .last()
        .unwrap()
        .end
}

/// A fork's request is the base byte for byte up to the end of its last message, then the
/// head's answer, the branch and the question, then the rest of the base byte for byte. An
/// earlier question whose answer has no text is left out.
#[test]
fn a_forks_body_extends_the_bases_messages_and_keeps_every_other_byte() {
    let answer = [json!({"type": "text", "text": "Hello."})];
    let branch = [
        ("First?".to_owned(), "One.".to_owned()),
        ("Empty?".to_owned(), String::new()),
    ];
    let body = fork_body(BASE.as_bytes(), Some(&answer), &branch, "Now?", None, None).unwrap();
    let end = last_message_end(BASE.as_bytes());
    assert_eq!(&body[..end], &BASE.as_bytes()[..end]);
    let tail = &BASE.as_bytes()[end..];
    assert!(body.ends_with(tail), "{}", String::from_utf8_lossy(&body));
    let middle = &body[end..body.len() - tail.len()];
    let appended: Value = serde_json::from_slice(&[b"[", &middle[1..], b"]"].concat()).unwrap();
    assert_eq!(middle[0], b',');
    assert_eq!(
        appended,
        json!([
            {"role": "assistant", "content": [{"type": "text", "text": "Hello."}]},
            {"role": "user", "content": [{"type": "text", "text": "First?"}]},
            {"role": "assistant", "content": [{"type": "text", "text": "One."}]},
            {"role": "user", "content": [{"type": "text", "text": "Now?"}]},
        ])
    );
    // No cache marker is added after the base's own.
    assert_eq!(
        String::from_utf8_lossy(&body)
            .matches("cache_control")
            .count(),
        1
    );
}

/// Without the head's answer, the question follows the base's messages at once.
#[test]
fn without_the_answer_the_question_follows_the_base() {
    let body = fork_body(BASE.as_bytes(), None, &[], "Now?", None, None).unwrap();
    let value: Value = serde_json::from_slice(&body).unwrap();
    let messages = value["messages"].as_array().unwrap();
    assert_eq!(messages.len(), 2);
    assert_eq!(
        messages[1],
        json!({"role": "user", "content": [{"type": "text", "text": "Now?"}]})
    );
}

/// `max_tokens` is the lower of the fork's limit and the base's; nothing else changes.
#[test]
fn max_tokens_is_the_lower_of_the_forks_and_the_bases() {
    let lowered = fork_body(BASE.as_bytes(), None, &[], "Q", Some(1000), None).unwrap();
    let kept = fork_body(BASE.as_bytes(), None, &[], "Q", Some(64000), None).unwrap();
    let unset = fork_body(BASE.as_bytes(), None, &[], "Q", None, None).unwrap();
    assert_eq!(
        String::from_utf8(lowered.clone()).unwrap().replacen(
            "\"max_tokens\":1000",
            "\"max_tokens\":32000",
            1
        ),
        String::from_utf8(unset.clone()).unwrap()
    );
    assert_eq!(kept, unset);
}

/// A base without messages is no base.
#[test]
fn a_body_without_messages_is_refused() {
    assert!(fork_body(br#"{"model":"m"}"#, None, &[], "Q", None, None).is_err());
}

/// A lowered question carries one effort change right before it, after the branch, and
/// the top-level members stay the base's.
#[test]
fn a_lowered_question_carries_one_effort_change_right_before_it() {
    let branch = [("First?".to_owned(), "One.".to_owned())];
    let body = fork_body(
        BASE.as_bytes(),
        None,
        &branch,
        "Now?",
        None,
        Some(ForkEffort::Low),
    )
    .unwrap();
    let plain = fork_body(BASE.as_bytes(), None, &branch, "Now?", None, None).unwrap();
    let value: Value = serde_json::from_slice(&body).unwrap();
    let messages = value["messages"].as_array().unwrap();
    assert_eq!(
        messages[messages.len() - 2],
        json!({"role": "system", "content": [], "output_config": {"effort": "low"}})
    );
    let mut without: Value = value.clone();
    without["messages"]
        .as_array_mut()
        .unwrap()
        .remove(messages.len() - 2);
    assert_eq!(without, serde_json::from_slice::<Value>(&plain).unwrap());
}

/// A kept request as Claude Code sent it: with `effort` at the top level, `thinking` of
/// `thinking_type`, and the per-turn beta when `beta`.
fn kept(effort: &str, thinking_type: &str, beta: bool) -> KeptRequest {
    let body = format!(
        r#"{{"model":"claude-opus-5-5","messages":[],"thinking":{{"type":"{thinking_type}"}},"output_config":{{"effort":"{effort}"}}}}"#
    );
    let mut headers = hyper::HeaderMap::new();
    let betas = if beta {
        "interleaved-thinking-2025-05-14,per-turn-control-2026-07-01,effort-2025-11-24"
    } else {
        "interleaved-thinking-2025-05-14,effort-2025-11-24"
    };
    headers.insert("anthropic-beta", betas.parse().unwrap());
    KeptRequest::new(
        Bytes::from(body),
        &headers,
        "/v1/messages?beta=true",
        "claude-opus-5-5",
        0,
        credential::Account {
            credential_id: "c".to_owned(),
            account_id: "a".to_owned(),
            plan_tier: None,
            routing: None,
        },
    )
}

#[test]
fn saved_fork_keeps_only_replay_headers_and_preserves_beta_order() {
    use super::forward::{AuthScheme, GatewayAuth, GatewayUpstream, Upstream};

    let mut headers = hyper::HeaderMap::new();
    for (name, value) in [
        ("connection", "x-only-for-this-connection"),
        ("x-only-for-this-connection", "connection-marker"),
        ("proxy-authorization", "proxy-marker"),
        ("authorization", "launch-marker"),
        ("x-api-key", "launch-key-marker"),
        ("cookie", "cookie-marker"),
        ("x-gateway-secret", "auth-marker"),
        ("x-gateway-fixed", "would-be-replaced"),
        ("x-app", "app-marker"),
        ("content-type", "application/json"),
        ("anthropic-beta", "first-beta"),
        ("anthropic-beta", "second-beta"),
    ] {
        headers.append(name, value.parse().unwrap());
    }
    let mut request = kept("high", "adaptive", false);
    request.headers = headers.clone();
    let request = request.with_upstream(
        &headers,
        &Upstream::Gateway(GatewayUpstream {
            base_url: "http://127.0.0.1:3210".into(),
            auth: GatewayAuth {
                header: "X-Gateway-Secret".into(),
                scheme: AuthScheme::Bearer,
            },
            headers: [("X-Gateway-Fixed".into(), "fresh-fixed".into())].into(),
            hosts: Vec::new(),
        }),
    );
    let base = ForkBase {
        request: Arc::new(request),
        answer: None,
    };
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("fork.base-v1");
    base.save(&file, "head", "fork", || {}).unwrap();
    let bytes = std::fs::read(&file).unwrap();
    let (metadata, body) = bytes.split_at(bytes.iter().position(|byte| *byte == b'\n').unwrap());
    let saved: Value = serde_json::from_slice(metadata).unwrap();
    let saved: Vec<(String, Vec<u8>)> = serde_json::from_value(saved["headers"].clone()).unwrap();
    assert_eq!(
        saved.len(),
        3,
        "unexpected raw header in saved bytes: {saved:?}"
    );
    assert_eq!(
        saved
            .iter()
            .filter(|(name, _)| name == "anthropic-beta")
            .map(|(_, value)| value.as_slice())
            .collect::<Vec<_>>(),
        [b"first-beta".as_slice(), b"second-beta".as_slice()]
    );
    assert!(saved
        .iter()
        .any(|(name, value)| name == "content-type" && value == b"application/json"));
    assert_eq!(&body[1..], base.body());
}

#[test]
fn saved_fork_refuses_a_mismatched_head_or_fork_and_nonregular_files() {
    let base = ForkBase {
        request: Arc::new(kept("high", "adaptive", false)),
        answer: None,
    };
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("fork.base-v1");
    base.save(&file, "head", "fork", || {}).unwrap();
    assert_eq!(
        ForkBase::load(&file, "head", "fork").unwrap().body(),
        base.body()
    );
    assert!(
        ForkBase::load(&file, "other-head", "fork").is_err(),
        "a copied base cannot cross heads"
    );
    assert!(
        ForkBase::load(&file, "head", "other-fork").is_err(),
        "a copied base cannot cross forks"
    );
    assert!(
        ForkBase::load(dir.path(), "head", "fork").is_err(),
        "a directory is not a base"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::{symlink, PermissionsExt};
        let link = dir.path().join("linked.base-v1");
        symlink(&file, &link).unwrap();
        assert!(
            ForkBase::load(&link, "head", "fork").is_err(),
            "a link is not a base"
        );
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(
            ForkBase::load(&file, "head", "fork").is_err(),
            "a broadly readable file is not a private base"
        );
    }
}

/// The hint lowers a question only below the head's own effort, under the per-turn beta,
/// and, for a model that needs it, under adaptive thinking.
#[test]
fn a_hint_lowers_only_below_the_heads_effort_under_the_beta_and_adaptive_thinking() {
    let hint = |effort, requires_adaptive| Hint {
        effort,
        requires_adaptive,
    };
    let adaptive = kept("high", "adaptive", true);
    assert_eq!(
        lowered(&adaptive, hint(ForkEffort::Low, true)),
        Some(ForkEffort::Low)
    );
    assert_eq!(lowered(&adaptive, hint(ForkEffort::High, true)), None);
    assert_eq!(
        lowered(&kept("max", "adaptive", true), hint(ForkEffort::High, true)),
        Some(ForkEffort::High)
    );
    assert_eq!(
        lowered(&kept("high", "enabled", true), hint(ForkEffort::Low, true)),
        None,
        "not adaptive"
    );
    assert_eq!(
        lowered(&kept("high", "enabled", true), hint(ForkEffort::Low, false)),
        Some(ForkEffort::Low)
    );
    assert_eq!(
        lowered(
            &kept("high", "adaptive", false),
            hint(ForkEffort::Low, true)
        ),
        None,
        "no per-turn beta"
    );
}

fn assembled(stream: &str) -> Assembler {
    let mut assembler = Assembler::default();
    assembler.feed(stream.as_bytes());
    assembler.end();
    assembler
}

fn events(blocks: &[Value], stop: &str) -> String {
    let mut stream = String::from(
        "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_x\",\"usage\":{\"input_tokens\":1}}}\n\n",
    );
    for (index, block) in blocks.iter().enumerate() {
        stream.push_str(&format!(
            "data: {}\n\n",
            json!({"type": "content_block_start", "index": index, "content_block": block})
        ));
    }
    stream.push_str(&format!(
        "data: {}\n\ndata: {{\"type\":\"message_stop\"}}\n\n",
        json!({"type": "message_delta", "delta": {"stop_reason": stop}})
    ));
    stream
}

/// A reply's stop decides how the fork's answer finished, and a tool call answers the text
/// before it.
#[test]
fn a_replys_stop_decides_its_finish_and_a_tool_call_keeps_the_text_before_it() {
    let text = json!({"type": "text", "text": "Plain."});
    for (stop, finish) in [
        ("end_turn", ReplyFinish::EndTurn),
        ("stop_sequence", ReplyFinish::EndTurn),
        ("max_tokens", ReplyFinish::MaxTokens),
        ("refusal", ReplyFinish::ModelError),
    ] {
        let (answered, finished) = answer(&assembled(&events(std::slice::from_ref(&text), stop)));
        assert_eq!(finished, finish, "{stop}");
        if finish != ReplyFinish::ModelError {
            assert_eq!(answered, "Plain.");
        }
    }
    let called = events(
        &[
            json!({"type": "thinking", "thinking": "hm", "signature": "s"}),
            json!({"type": "text", "text": "Before."}),
            json!({"type": "tool_use", "id": "t", "name": "echo", "input": {}}),
            json!({"type": "text", "text": "After."}),
        ],
        "tool_use",
    );
    assert_eq!(
        answer(&assembled(&called)),
        ("Before.".to_owned(), ReplyFinish::ToolCall)
    );
}
