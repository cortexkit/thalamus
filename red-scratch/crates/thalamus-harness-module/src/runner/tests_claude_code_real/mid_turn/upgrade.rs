use super::super::*;

const NATIVE: &str = "claude-upgrade-byte-probe";
const NEXT: &str = "Resume and answer once.";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.335 in THALAMUS_CLAUDE_CODE_BIN and 2.1.332 in THALAMUS_CC_MID_TURN_RESUME_BIN"]
async fn real_claude_code_upgrade_from_2_1_332_keeps_request_bytes_except_billing_stamp() {
    if real_claude_version() != "2.1.335" {
        return;
    }
    let old = executable("THALAMUS_CC_MID_TURN_RESUME_BIN", "2.1.332");
    let new = executable("THALAMUS_CLAUDE_CODE_BIN", "2.1.335");
    let (control_seed, control) = resumed(&old, &old).await;
    let (upgrade_seed, upgrade) = resumed(&old, &new).await;
    assert!(
        control_seed == upgrade_seed,
        "the two seed runs sent different bytes"
    );
    assert!(
        without_billing_stamp(&control, "2.1.332") == without_billing_stamp(&upgrade, "2.1.335"),
        "the upgrade changed other provider request bytes"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.358, 2.1.357, 2.1.356, 2.1.355, 2.1.354, 2.1.353, 2.1.352, 2.1.351, 2.1.350, 2.1.349, 2.1.348, 2.1.347, 2.1.346, 2.1.341 or 2.1.337 in THALAMUS_CLAUDE_CODE_BIN and its rollback binary in THALAMUS_CC_MID_TURN_RESUME_BIN"]
async fn real_claude_code_upgrade_and_rollback_keep_cached_prefix_bytes() {
    let new_version = real_claude_version();
    let old_version = match new_version {
        "2.1.358" => "2.1.357",
        "2.1.357" => "2.1.356",
        "2.1.356" => "2.1.355",
        "2.1.355" => "2.1.354",
        "2.1.354" => "2.1.353",
        "2.1.353" => "2.1.352",
        "2.1.352" => "2.1.351",
        "2.1.351" => "2.1.350",
        "2.1.350" => "2.1.349",
        "2.1.349" => "2.1.348",
        "2.1.348" => "2.1.347",
        "2.1.347" => "2.1.346",
        "2.1.346" => "2.1.341",
        "2.1.341" => "2.1.337",
        "2.1.337" => "2.1.336",
        _ => return,
    };
    let old = executable("THALAMUS_CC_MID_TURN_RESUME_BIN", old_version);
    let new = executable("THALAMUS_CLAUDE_CODE_BIN", new_version);
    for (writer, writer_version, reader, reader_version) in [
        (&old, old_version, &new, new_version),
        (&new, new_version, &old, old_version),
    ] {
        let (control_seed, control) = resumed(writer, writer).await;
        let (cross_version_seed, cross_version) = resumed(writer, reader).await;
        assert!(
            control_seed == cross_version_seed,
            "the two seed runs sent different bytes on {writer_version}"
        );
        let control = without_entrypoint_metadata(&control, writer_version);
        let cross_version = without_entrypoint_metadata(&cross_version, reader_version);
        assert_eq!(
            without_billing_stamp(control.as_bytes(), writer_version),
            without_billing_stamp(cross_version.as_bytes(), reader_version),
            "{writer_version} → {reader_version} changed bytes outside the billing stamp and entrypoint metadata"
        );
    }
}

/// Verify the entrypoint outside the cached prefix separately, then remove only its
/// exact wire bytes for the comparison, without reserializing the request.
fn without_entrypoint_metadata<'a>(body: &'a [u8], version: &str) -> std::borrow::Cow<'a, str> {
    let parsed: Value = serde_json::from_slice(body).unwrap();
    let user_id: Value =
        serde_json::from_str(parsed["metadata"]["user_id"].as_str().unwrap()).unwrap();
    let entrypoint = user_id.as_object().unwrap().get("cc_entrypoint");
    let body = std::str::from_utf8(body).unwrap();
    if !matches!(
        version,
        "2.1.346"
            | "2.1.347"
            | "2.1.348"
            | "2.1.349"
            | "2.1.350"
            | "2.1.351"
            | "2.1.352"
            | "2.1.353"
            | "2.1.354"
            | "2.1.355"
            | "2.1.356"
            | "2.1.357"
            | "2.1.358"
    ) {
        assert_eq!(entrypoint, None, "unexpected entrypoint on {version}");
        return body.into();
    }
    assert_eq!(entrypoint, Some(&json!("sdk-cli")));
    let tail = r#",\"cc_entrypoint\":\"sdk-cli\"}""#;
    let (before, after) = body
        .split_once(tail)
        .expect("the entrypoint ends Claude Code's JSON-encoded user_id");
    assert!(!after.contains(tail), "the entrypoint must occur only once");
    format!("{before}}}\"{after}").into()
}

fn executable(env: &str, version: &str) -> PathBuf {
    let bin = PathBuf::from(std::env::var_os(env).unwrap());
    let result = std::process::Command::new(&bin)
        .arg("--version")
        .output()
        .unwrap();
    assert!(result.status.success());
    assert_eq!(
        String::from_utf8_lossy(&result.stdout).trim(),
        format!("{version} (Claude Code)")
    );
    bin
}

async fn resumed(old: &Path, next: &Path) -> (Vec<Vec<u8>>, Vec<u8>) {
    let mut rig = Rig::start_running(
        crate::tests::scratch::scratch("claude-upgrade-byte-probe"),
        None,
        &json!({}),
        old.into(),
    )
    .await;
    let routed = rig.route_through_gateway().await;
    routed.answer([
        calls_reply(
            "msg_upgrade_tool",
            &[("toolu_upgrade_echo", json!({"text": "hi"}))],
        ),
        named_reply("msg_upgrade_seed", "Echo answered."),
    ]);
    let binding = rig.binding(NATIVE);
    let started = rig
        .call(
            &binding,
            "harness.host_start",
            json!({
                "send_id": "start", "plan": plan(), "model": model(),
            }),
        )
        .await;
    assert_eq!(started["started"], true);
    let config = rig
        .root
        .join("claude-code/sessions")
        .join(crate::claude_code::host::session_uuid(NATIVE).to_string())
        .join("config");
    // Both independent test homes use the same synthetic device ID so the raw
    // request metadata can be compared without changing any bytes after capture.
    std::fs::create_dir_all(&config).unwrap();
    std::fs::write(
        config.join(".claude.json"),
        json!({"userID": "a".repeat(64)}).to_string(),
    )
    .unwrap();
    let adopted = rig
        .call(
            &binding,
            "session.adopt",
            json!({"send_id": "adopt", "plan": plan()}),
        )
        .await;
    assert_eq!(adopted["owner_bound"], true);
    let first = rig
        .turn(
            &binding,
            json!({"prompt":"Please run echo.", "send_id":"seed"}),
        )
        .await;
    assert_eq!(first["state"], "completed", "seed: {first}");
    let seed = bodies(&routed);
    assert_eq!(seed.len(), 2);
    assert!(String::from_utf8_lossy(&seed[1]).contains("tool_result"));
    drop(routed);

    rig.config.executable = next.into();
    rig.restart().await;
    let routed = rig.route_through_gateway().await;
    routed.answer([named_reply("msg_upgrade_next", "Resumed.")]);
    let status = rig
        .turn(&binding, json!({"prompt": NEXT, "send_id":"next"}))
        .await;
    assert_eq!(status["state"], "completed", "resumed: {status}");
    let mut requests = bodies(&routed);
    assert_eq!(requests.len(), 1);
    let request = requests.pop().unwrap();
    let body: Value = serde_json::from_slice(&request).unwrap();
    let messages = body["messages"].to_string();
    for marker in ["Please run echo.", "tool_result", "Echo answered.", NEXT] {
        assert!(
            messages.contains(marker),
            "the resumed history is missing {marker}"
        );
    }
    rig.host.shutdown().await;
    (seed, request)
}

fn bodies(routed: &Routed) -> Vec<Vec<u8>> {
    routed
        .upstream
        .received
        .lock()
        .unwrap()
        .iter()
        .filter_map(|entry| {
            let body: Value = serde_json::from_slice(&entry.body).ok()?;
            body["tools"]
                .as_array()
                .is_some_and(|tools| !tools.is_empty())
                .then(|| entry.body.clone())
        })
        .collect()
}

fn without_billing_stamp<'a>(body: &'a [u8], version: &str) -> (&'a str, &'a str) {
    let parsed: Value = serde_json::from_slice(body).unwrap();
    let stamp = parsed["system"][0]["text"]
        .as_str()
        .unwrap()
        .strip_prefix("x-anthropic-billing-header: cc_version=")
        .and_then(|line| line.strip_suffix("; cc_entrypoint=sdk-cli;"))
        .expect("Claude Code's billing stamp is the first system block");
    let suffix = stamp
        .strip_prefix(version)
        .and_then(|tag| tag.strip_prefix('.'))
        .unwrap();
    assert!(suffix.len() == 3 && suffix.bytes().all(|b| b.is_ascii_hexdigit()));
    let (before, after) = std::str::from_utf8(body)
        .unwrap()
        .split_once(&format!("cc_version={stamp};"))
        .expect("the billing stamp occurs verbatim in the wire body");
    assert!(!after.contains(&format!("cc_version={stamp};")));
    (before, after)
}
