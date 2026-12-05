use super::{model, native_of, plan, server_api, upload, Rig, PNG};
use base64::Engine;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};

pub(super) const LABEL: &str = "real-opencode2-binary-versions";

fn binaries() -> (PathBuf, PathBuf) {
    let path = |name| {
        PathBuf::from(std::env::var_os(name).unwrap_or_else(|| {
            panic!("set {name} to the verified OpenCode 2.4.4 or 2.4.5 executable")
        }))
    };
    (
        path("THALAMUS_OPENCODE2_BIN"),
        path("THALAMUS_OPENCODE2_COMPARE_BIN"),
    )
}

pub(super) fn executable_version(binary: &Path) -> String {
    let output = std::process::Command::new(binary)
        .arg("--version")
        .output()
        .unwrap();
    assert!(output.status.success(), "{} --version", binary.display());
    let stdout = std::str::from_utf8(&output.stdout).unwrap();
    thalamus_harness_opencode::host::parse_version_output(stdout).unwrap()
}

async fn rig(binary: &Path, claude: bool) -> Rig {
    Rig::start_configured_host(
        LABEL,
        None,
        Default::default(),
        claude,
        None,
        (None, None),
        |_, config| config.executable = binary.to_owned(),
    )
    .await
}

async fn version(rig: &Rig) -> String {
    let client = rig.running.host().running_client().await.unwrap();
    crate::agent_streams::server::client_version(&client)
        .await
        .unwrap()
}

fn assert_version_pair(first: &str, second: &str) {
    assert!(
        matches!((first, second), ("2.4.4", "2.4.5") | ("2.4.5", "2.4.4")),
        "expected to compare OpenCode 2.4.4 and 2.4.5, got {first} and {second}"
    );
}

/// The loopback server saves the incoming bytes before parsing the JSON. Compare those
/// bytes, not a reconstruction that could hide a change in ordering or escaping.
fn next_request(rig: &Rig, turns: usize, path: &str, marker: &str) -> (String, Value) {
    let captures = rig.captures();
    assert_eq!(captures.len(), turns, "expected one request per turn");
    let last = captures.last().unwrap();
    assert_eq!(last["path"], path);
    let raw = last["raw_body"].as_str().expect("raw capture enabled");
    let body: Value = serde_json::from_str(raw).unwrap();
    assert!(body["messages"].to_string().contains(marker), "{body}");
    (raw.to_owned(), body)
}

async fn next_after_unsigned_thinking(writer: &Path, reader: &Path) -> (String, String) {
    let mut rig = rig(writer, true).await;
    assert_eq!(version(&rig).await, "2.4.5");
    let binding = rig.binding("ses_empty_thinking");
    let first = rig
        .turn(
            &binding,
            json!({"prompt": "THINK_EMPTY_SIGNATURE:UNSIGNEDHISTORY", "send_id": "one",
                "model": {"provider": "claude", "model": "claude-opus-5-5"}, "plan": plan(&[])}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");
    let native = native_of(&rig, &binding);
    let stored = server_api(
        &rig,
        "GET",
        &format!("/api/session/{native}/message?order=asc&limit=100"),
        None,
    );
    assert!(
        stored["data"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|row| row["content"].as_array())
            .flatten()
            .any(|part| part["type"] == "reasoning"
                && part["text"] == "Thought UNSIGNEDHISTORY"
                && part["native"]["signature"] == ""),
        "the custom provider's empty signature must be present in stored history: {stored}"
    );

    rig.config.executable = reader.to_owned();
    rig.restart().await;
    let version = version(&rig).await;
    let second = rig
        .turn(
            &binding,
            json!({"prompt": "Continue after thinking.", "send_id": "two"}),
        )
        .await;
    assert_eq!(second["state"], "completed", "{second}");
    let (raw, body) = next_request(&rig, 2, "/v1/messages", "Continue after thinking.");
    assert!(
        body["messages"]
            .to_string()
            .contains("Said UNSIGNEDHISTORY"),
        "{body}"
    );
    assert!(
        !body["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|message| message["content"].as_array())
            .flatten()
            .any(|part| part["type"] == "thinking"),
        "OpenCode {version} replayed unsigned thinking: {body}"
    );
    rig.running.shutdown().await;
    (version, raw)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.4 and 2.4.5 in THALAMUS_OPENCODE2_BIN and THALAMUS_OPENCODE2_COMPARE_BIN; loopback model"]
async fn real_opencode2_omits_empty_signature_on_a_custom_anthropic_provider() {
    let (primary, other) = binaries();
    let a = executable_version(&primary);
    let b = executable_version(&other);
    assert_version_pair(&a, &b);
    // 2.4.4 drops an empty signature as it receives it. Start both continuations
    // with history stored by 2.4.5 so both readers see the same empty signature.
    let writer = if a == "2.4.5" { &primary } else { &other };
    let (primary_version, primary_bytes) = next_after_unsigned_thinking(writer, &primary).await;
    assert_eq!(primary_version, a);
    let (other_version, other_bytes) = next_after_unsigned_thinking(writer, &other).await;
    assert_eq!(other_version, b);
    assert_eq!(primary_bytes, other_bytes, "OpenCode {a} versus {b}");
}

async fn request_after_reopen(writer: &Path, reader: &Path) -> (String, String, String) {
    let mut rig = rig(writer, false).await;
    let written_with = version(&rig).await;
    let binding = rig.binding("ses_cross_version_reopen");
    let first_plan = plan(&[]);
    // A session without a compaction provider leaves out OpenCode's system notes on the
    // first request after reopening.
    assert!(first_plan.get("compaction_item").is_none());
    let first = rig
        .turn(
            &binding,
            json!({"prompt": "Remember this text.", "send_id": "one", "model": model(), "plan": first_plan}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");
    let png = base64::engine::general_purpose::STANDARD
        .decode(PNG)
        .unwrap();
    let upload_id = upload(&rig, &binding, &png).await;
    let photo = rig
        .turn(
            &binding,
            json!({"prompt": "Remember this PNG.", "send_id": "two",
                "content": [{"type": "upload", "upload_id": upload_id}]}),
        )
        .await;
    assert_eq!(photo["state"], "completed", "{photo}");
    let native = native_of(&rig, &binding);
    let writer_pid = rig.running.server_pid().await.unwrap();
    // Both arms stop the server. Only the executable changes; the native session and
    // Thalamus store stay in the same data folder, with no export or import in between.
    rig.config.executable = reader.to_owned();
    rig.restart().await;
    let reopened_with = version(&rig).await;
    assert_ne!(rig.running.server_pid().await.unwrap(), writer_pid);
    let continued = rig
        .turn(
            &binding,
            json!({"prompt": "Refer back to both.", "send_id": "three"}),
        )
        .await;
    assert_eq!(continued["state"], "completed", "{continued}");
    assert_eq!(native_of(&rig, &binding), native);
    let (raw, body) = next_request(&rig, 3, "/v1/chat/completions", "Refer back to both.");
    let messages = body["messages"].to_string();
    assert!(
        !messages.contains("The Code Mode tool catalog has changed."),
        "OpenCode {reopened_with} sent its own catalog note: {body}"
    );
    for retained in [
        "Remember this text.",
        "Remember this PNG.",
        "PROBE_DONE",
        PNG,
    ] {
        assert!(messages.contains(retained), "missing {retained}: {body}");
    }
    rig.running.shutdown().await;
    (written_with, reopened_with, raw)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.4 and 2.4.5 in THALAMUS_OPENCODE2_BIN and THALAMUS_OPENCODE2_COMPARE_BIN; loopback model"]
async fn real_opencode2_reopens_on_the_other_binary_without_changing_request_bytes() {
    let (primary, other) = binaries();
    let (a, same, control) = request_after_reopen(&primary, &primary).await;
    let (writer, b, changed) = request_after_reopen(&primary, &other).await;
    assert_eq!(a, same);
    assert_eq!(a, writer);
    assert_version_pair(&a, &b);
    assert_eq!(control, changed, "OpenCode {a} reopened by {a} versus {b}");
}
