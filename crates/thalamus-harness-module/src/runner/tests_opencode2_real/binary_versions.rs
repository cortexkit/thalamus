use super::{model, native_of, plan, sealed_launch, server_api, upload, Rig, PNG};
use base64::Engine;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};

pub(super) const LABEL: &str = "real-opencode2-binary-versions";

fn binaries() -> (PathBuf, PathBuf) {
    let path = |name| {
        PathBuf::from(std::env::var_os(name).unwrap_or_else(|| {
            panic!(
                "set {name} to a verified OpenCode 2.4.4, 2.4.5, 2.4.6, 2.5.0, 2.5.1, 2.6.0, 2.6.1, 2.6.2, 2.6.3, 2.6.4, 2.6.5, 2.6.6 or 2.6.7 executable"
            )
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
    crate::opencode2::runner_hosts::client_version(&client)
        .await
        .unwrap()
}

#[cfg(unix)]
#[tokio::test]
#[ignore = "needs the pinned OpenCode 2 executable"]
async fn real_opencode2_move_formats_follow_the_file_only_when_no_server_runs() {
    use crate::agent_data::receive::{Receiver, TestInventory};
    use crate::agent_streams::stand_in::StandInDoor;
    use std::{fs, os::unix::fs::PermissionsExt, sync::Arc};

    let running = Rig::start_configured_host(
        LABEL,
        None,
        Default::default(),
        false,
        None,
        (None, None),
        |root, config| {
            let selected = root.join("selected-opencode");
            std::os::unix::fs::symlink(&config.executable, &selected).unwrap();
            config.executable = selected;
        },
    )
    .await;
    let path = &running.config.executable;
    let a = version(&running).await;
    let b = "2.99.17";
    let replace = |script: &str| {
        let next = path.with_extension("next");
        fs::write(&next, format!("#!/bin/sh\n{script}\n")).unwrap();
        fs::set_permissions(&next, fs::Permissions::from_mode(0o700)).unwrap();
        fs::rename(next, path).unwrap();
    };

    let idle_root = running.root.join("idle");
    fs::create_dir(&idle_root).unwrap();
    let (store, ledger) = crate::tests::open(&idle_root.join("store.db"));
    let (idle_runner, idle, _) = Rig::open_with_watcher(
        &store,
        &ledger,
        &running.config,
        &idle_root,
        &running.provider,
        None,
        running.generation,
        None,
        None,
        &running.secrets,
        false,
        false,
    )
    .await;
    // A host starts a server by itself. This one is to be without.
    idle.host().start_server().await.unwrap();
    idle.host().shutdown().await;
    for (runner, host, root) in [
        (&idle_runner, idle.host(), &idle_root),
        (&running.runner, running.running.host(), &running.root),
    ] {
        runner.set_move_receiver(Receiver::new(
            root,
            Arc::new(StandInDoor::new()),
            Arc::new(TestInventory {
                roots: vec![],
                resolves: "the-project",
            }),
            Some(host.clone()),
        ));
    }
    async fn formats(runner: &super::Runner) -> Value {
        let request =
            cortexkit_role_agent_data::request::Request::decode("agent_data.describe", &json!({}))
                .unwrap();
        runner.agent_data(request).await.unwrap()["formats"].clone()
    }
    let expected = |version: &str| {
        let format = format!("opencode2/{version}/1");
        json!({"writes": {"opencode2-session": format}, "reads": [format]})
    };
    assert_eq!(formats(&idle_runner).await, expected(&a));
    replace(&format!("echo opencode v{b}"));
    assert_eq!(formats(&idle_runner).await, expected(b));
    assert_eq!(formats(&running.runner).await, expected(&a));
    replace("exit 1");
    assert_eq!(
        formats(&idle_runner).await,
        json!({"writes": {}, "reads": []})
    );
    replace(&format!("echo opencode v{b}"));
    assert_eq!(formats(&idle_runner).await, expected(b));
    running.running.host().shutdown().await;
}

/// OpenCode 2.5.1 is the rollback release for 2.6.x.
fn is_rollback_pair(first: &str, second: &str) -> bool {
    matches!(
        (first, second),
        (
            "2.6.0" | "2.6.1" | "2.6.2" | "2.6.3" | "2.6.4" | "2.6.5" | "2.6.6" | "2.6.7",
            "2.5.1"
        ) | (
            "2.5.1",
            "2.6.0" | "2.6.1" | "2.6.2" | "2.6.3" | "2.6.4" | "2.6.5" | "2.6.6" | "2.6.7"
        )
    )
}

fn is_exact_responses_pair(first: &str, second: &str) -> bool {
    matches!(
        (first, second),
        ("2.4.6" | "2.5.1", "2.5.0")
            | ("2.5.0", "2.4.6" | "2.5.1")
            | ("2.6.1", "2.6.2")
            | ("2.6.2", "2.6.1")
            | ("2.6.2", "2.6.3")
            | ("2.6.3", "2.6.2")
            | ("2.6.3", "2.6.4")
            | ("2.6.4", "2.6.3")
            | ("2.6.4", "2.6.5")
            | ("2.6.5", "2.6.4")
            | ("2.6.5", "2.6.6")
            | ("2.6.6", "2.6.5")
            | ("2.6.6", "2.6.7")
            | ("2.6.7", "2.6.6")
            | ("2.6.7", "2.7.0")
            | ("2.7.0", "2.6.7")
    ) || is_rollback_pair(first, second)
}

fn assert_version_pair(first: &str, second: &str) {
    assert!(
        matches!(
            (first, second),
            ("2.4.4" | "2.4.6", "2.4.5") | ("2.4.5", "2.4.4" | "2.4.6")
        ) || is_exact_responses_pair(first, second),
        "expected OpenCode 2.4.4/2.4.5, 2.4.5/2.4.6, 2.4.6/2.5.0, 2.5.0/2.5.1, 2.5.1/2.6.x, 2.6.1/2.6.2, 2.6.2/2.6.3, 2.6.3/2.6.4, 2.6.4/2.6.5, 2.6.5/2.6.6 or 2.6.6/2.6.7, got {first} and {second}"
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
    assert_eq!(version(&rig).await, executable_version(writer));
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
#[ignore = "needs a verified OpenCode pair in THALAMUS_OPENCODE2_BIN and THALAMUS_OPENCODE2_COMPARE_BIN; loopback model"]
async fn real_opencode2_omits_empty_signature_on_a_custom_anthropic_provider() {
    let (primary, other) = binaries();
    let a = executable_version(&primary);
    let b = executable_version(&other);
    assert_version_pair(&a, &b);
    // Both readers must see the same empty signature. OpenCode 2.4.4 didn't store it, so
    // use 2.4.5 when available; the other pairs can use the older writer.
    let writer = if a == "2.4.5" || (b != "2.4.5" && a < b) {
        &primary
    } else {
        &other
    };
    let (primary_version, primary_bytes) = next_after_unsigned_thinking(writer, &primary).await;
    assert_eq!(primary_version, a);
    let (other_version, other_bytes) = next_after_unsigned_thinking(writer, &other).await;
    assert_eq!(other_version, b);
    assert_eq!(primary_bytes, other_bytes, "OpenCode {a} versus {b}");
}

fn assert_database_copy(rig: &Rig, version: &str, native: &str, last_prompt: &str) {
    let path = rig.root.join(format!(
        "opencode2-server/data/opencode/opencode.db.before-{version}"
    ));
    let copy = crate::host_db::open_readonly(&path)
        .unwrap_or_else(|error| panic!("rollback copy {}: {error}", path.display()));
    let (integrity, saved): (String, bool) = copy
        .read(|conn| {
            let integrity = conn.query_row("PRAGMA quick_check", [], |row| row.get(0))?;
            let saved = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM session_message\n\
                 WHERE session_id=?1 AND type='user' AND instr(data, ?2) > 0)",
                [native, last_prompt],
                |row| row.get(0),
            )?;
            Ok((integrity, saved))
        })
        .unwrap();
    assert_eq!(integrity, "ok", "{}", path.display());
    assert!(saved, "{} is missing {last_prompt}", path.display());
}

async fn request_after_reopen(writer: &Path, reader: &Path) -> (String, String, [String; 2]) {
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
    if writer != reader {
        assert_database_copy(&rig, &reopened_with, &native, "Remember this PNG.");
    }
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
        !messages.contains("The Code Mode tool catalog has changed.")
            && !messages.contains("Code Mode catalog updated."),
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

    // Reopen again with the original writer, including the turn written by the intervening
    // binary. This tests that it can read newer writes, not just its own old data.
    let reader_pid = rig.running.server_pid().await.unwrap();
    rig.config.executable = writer.to_owned();
    rig.restart().await;
    assert_eq!(version(&rig).await, written_with);
    assert_ne!(rig.running.server_pid().await.unwrap(), reader_pid);
    if writer != reader {
        assert_database_copy(&rig, &written_with, &native, "Refer back to both.");
    }
    let returned = rig
        .turn(
            &binding,
            json!({"prompt": "Continue after returning.", "send_id": "four"}),
        )
        .await;
    assert_eq!(returned["state"], "completed", "{returned}");
    assert_eq!(native_of(&rig, &binding), native);
    let (returned_bytes, returned_body) =
        next_request(&rig, 4, "/v1/chat/completions", "Continue after returning.");
    let returned_messages = returned_body["messages"].to_string();
    for retained in ["Remember this text.", "Refer back to both.", PNG] {
        assert!(
            returned_messages.contains(retained),
            "missing {retained}: {returned_body}"
        );
    }
    rig.running.shutdown().await;
    (written_with, reopened_with, [raw, returned_bytes])
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a verified OpenCode pair in THALAMUS_OPENCODE2_BIN and THALAMUS_OPENCODE2_COMPARE_BIN; loopback model"]
async fn real_opencode2_reopens_on_the_other_binary_without_changing_request_bytes() {
    let (primary, other) = binaries();
    let (a, same, control) = request_after_reopen(&primary, &primary).await;
    let (writer, b, changed) = request_after_reopen(&primary, &other).await;
    assert_eq!(a, same);
    assert_eq!(a, writer);
    assert_version_pair(&a, &b);
    assert_eq!(
        control[0], changed[0],
        "OpenCode {a} reopened by {a} versus {b}"
    );
    assert_eq!(
        control[1], changed[1],
        "OpenCode {a} after an intervening turn from {a} versus {b}"
    );
}

async fn responses_after_reopen(writer: &Path, reader: &Path, image: bool) -> String {
    let mut rig = Rig::start_configured_host(
        LABEL,
        None,
        Default::default(),
        false,
        None,
        (None, None),
        |root, config| {
            config.executable = writer.to_owned();
            sealed_launch::configure_responses(root, &mut config.providers);
        },
    )
    .await;
    assert_eq!(version(&rig).await, executable_version(writer));
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "RESPONSES_TOOL_RESULT"}]}),
    );
    // Both arms choose the same native head id, which Responses sends as its cache key.
    let id = "ses_responses_replay";
    let binding = rig.binding(id);
    let started = rig
        .call(
            &binding,
            "harness.host_start",
            json!({"send_id": "start", "plan": plan(&["aft", "prefrontal-core"]),
                "model": sealed_launch::responses_model()}),
        )
        .await;
    assert_eq!(started["started"], true, "{started}");
    let first = rig
        .turn(
            &binding,
            json!({"prompt": "RESPONSES_REPLAY_TOOL", "send_id": "one"}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");
    assert_eq!(rig.captures().len(), 2, "tool call and its continuation");
    if image {
        let png = base64::engine::general_purpose::STANDARD
            .decode(PNG)
            .unwrap();
        let upload_id = upload(&rig, &binding, &png).await;
        let photo = rig
            .turn(
                &binding,
                json!({"prompt":"Keep this image for replay.","send_id":"photo",
            "content":[{"type":"upload","upload_id":upload_id}]}),
            )
            .await;
        assert_eq!(photo["state"], "completed", "{photo}");
    }
    let pid = rig.running.server_pid().await.unwrap();

    rig.config.executable = reader.to_owned();
    rig.restart().await;
    assert_eq!(version(&rig).await, executable_version(reader));
    assert_ne!(rig.running.server_pid().await.unwrap(), pid);
    let next = rig
        .turn(
            &binding,
            json!({"prompt": "Continue after the tool.", "send_id": "two"}),
        )
        .await;
    assert_eq!(next["state"], "completed", "{next}");
    assert_eq!(native_of(&rig, &binding), id);
    let mut requests = rig.captures();
    assert_eq!(requests.len(), 3 + usize::from(image));
    let reopened = requests.pop().unwrap();
    assert_eq!(reopened["path"], "/v1/responses");
    let body = reopened["raw_body"].as_str().expect("raw capture enabled");
    assert!(body.contains("Continue after the tool."));
    assert!(body.contains("RESPONSES_TOOL_RESULT"));
    rig.running.shutdown().await;
    body.to_owned()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.5 and 2.4.6 in THALAMUS_OPENCODE2_BIN and THALAMUS_OPENCODE2_COMPARE_BIN; loopback model"]
async fn real_opencode2_responses_adds_only_status_to_a_replayed_tool_call() {
    let (primary, other) = binaries();
    let (old, new) = match (
        executable_version(&primary).as_str(),
        executable_version(&other).as_str(),
    ) {
        ("2.4.5", "2.4.6") => (&primary, &other),
        ("2.4.6", "2.4.5") => (&other, &primary),
        versions => panic!("expected OpenCode 2.4.5 and 2.4.6, got {versions:?}"),
    };
    let control = responses_after_reopen(old, old, false).await;
    let changed = responses_after_reopen(old, new, false).await;
    let mut decoded: Value = serde_json::from_str(&changed).unwrap();
    let calls: Vec<_> = decoded["input"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .filter(|item| item["type"] == "function_call")
        .collect();
    let [call]: [&mut Value; 1] = calls.try_into().expect("one replayed function call");
    assert_eq!(call["name"], "bash");
    assert_eq!(
        call.as_object_mut().unwrap().remove("status"),
        Some(json!("completed"))
    );
    assert_eq!(decoded, serde_json::from_str::<Value>(&control).unwrap());

    // Removing the member must also recover the exact control bytes, not just its JSON.
    let field = ",\"status\":\"completed\"";
    assert!(
        changed.match_indices(field).any(|(start, _)| {
            control.len() + field.len() == changed.len()
                && control.starts_with(&changed[..start])
                && control.ends_with(&changed[start + field.len()..])
        }),
        "OpenCode 2.4.5: {control}\nOpenCode 2.4.6: {changed}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.6/2.5.0, 2.5.0/2.5.1, 2.5.1/2.6.x, 2.6.1/2.6.2, 2.6.2/2.6.3, 2.6.3/2.6.4, 2.6.4/2.6.5, 2.6.5/2.6.6 or 2.6.6/2.6.7 in THALAMUS_OPENCODE2_BIN and THALAMUS_OPENCODE2_COMPARE_BIN; loopback model"]
async fn real_opencode2_responses_replays_tool_calls_without_changing_request_bytes() {
    let (primary, other) = binaries();
    let a = executable_version(&primary);
    let b = executable_version(&other);
    assert!(is_exact_responses_pair(&a, &b), "got {a} and {b}");
    let control = responses_after_reopen(&primary, &primary, false).await;
    let changed = responses_after_reopen(&primary, &other, false).await;
    let decoded: Value = serde_json::from_str(&control).unwrap();
    assert!(
        decoded["input"].as_array().unwrap().iter().any(|item| {
            item["type"] == "function_call"
                && item["name"] == "bash"
                && item["status"] == "completed"
        }),
        "no completed tool replay: {control}"
    );
    assert_eq!(control, changed, "OpenCode {a} reopened by {a} versus {b}");
    if matches!(
        (a.as_str(), b.as_str()),
        ("2.6.7", "2.7.0") | ("2.7.0", "2.6.7")
    ) {
        let control = responses_after_reopen(&primary, &primary, true).await;
        let changed = responses_after_reopen(&primary, &other, true).await;
        assert!(control.contains("input_image"));
        assert_eq!(control, changed, "image replay from OpenCode {a} to {b}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.5.1/2.6.x in THALAMUS_OPENCODE2_BIN and THALAMUS_OPENCODE2_COMPARE_BIN; loopback Responses model"]
async fn real_opencode2_responses_image_rollback_changes_only_default_detail() {
    let (writer, other) = binaries();
    let a = executable_version(&writer);
    let b = executable_version(&other);
    assert!(is_rollback_pair(&a, &b), "got {a} and {b}");
    let same = responses_after_reopen(&writer, &writer, true).await;
    let changed = responses_after_reopen(&writer, &other, true).await;
    let (old, new) = if a == "2.5.1" {
        (same, changed)
    } else {
        (changed, same)
    };
    let image = format!(r#""type":"input_image","image_url":"data:image/png;base64,{PNG}""#);
    assert_eq!(old.matches(&image).count(), 1, "{old}");
    let with_detail = format!(r#"{image},"detail":"auto""#);
    assert_eq!(new.matches(&with_detail).count(), 1, "{new}");
    assert_eq!(new.replacen(&with_detail, &image, 1), old);
}
