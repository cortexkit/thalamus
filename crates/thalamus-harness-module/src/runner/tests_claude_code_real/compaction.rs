//! The runner's compaction on real Claude Code 2.1.318: the model limits the host sizes a
//! session's compaction by, and the compaction marker the host has Claude Code write.
use super::*;
use std::collections::BTreeMap;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

/// Wait up to `wait` for the next stdout event of `lines` that `wanted` takes.
async fn next_event(
    lines: &mut tokio::io::Lines<tokio::io::BufReader<tokio::process::ChildStdout>>,
    wait: Duration,
    wanted: impl Fn(&Value) -> bool,
) -> Value {
    let deadline = tokio::time::Instant::now() + wait;
    loop {
        let line = tokio::time::timeout_at(deadline, lines.next_line())
            .await
            .expect("Claude Code wrote no awaited event in time")
            .unwrap()
            .expect("Claude Code's stdout closed");
        if let Ok(event) = serde_json::from_str::<Value>(&line) {
            if wanted(&event) {
                return event;
            }
        }
    }
}

/// Write `line` to a Claude Code process's input.
async fn write_line(stdin: &mut tokio::process::ChildStdin, line: &str) {
    stdin
        .write_all(format!("{line}\n").as_bytes())
        .await
        .unwrap();
    stdin.flush().await.unwrap();
}

/// The first value named `key` anywhere in `value`.
fn find<'a>(value: &'a Value, key: &str) -> Option<&'a Value> {
    match value {
        Value::Object(members) => members
            .get(key)
            .or_else(|| members.values().find_map(|member| find(member, key))),
        Value::Array(items) => items.iter().find_map(|item| find(item, key)),
        _ => None,
    }
}

/// What Claude Code 2.1.318 itself gives as `model`'s window and output limit: one
/// process launched as the host launches a session (its arguments and environment, the
/// module's mod), against the stand-in, takes one prompt, then answers the
/// `get_context_usage` control request. The window is that answer's `maxTokens`; the output
/// limit is the `max_tokens` the prompt's request carried, as the request journal records
/// it.
async fn claude_codes_limits(root: &Path, port: u16, model: &str) -> (u64, u64) {
    let folder = root.join(format!("session-{model}"));
    let project = root.join("project");
    std::fs::create_dir_all(&project).unwrap();
    let session = uuid::Uuid::new_v4();
    let spec = crate::claude_code::process::Spec {
        executable: PathBuf::from(
            std::env::var_os("THALAMUS_CLAUDE_CODE_BIN")
                .expect("set THALAMUS_CLAUDE_CODE_BIN to Claude Code 2.1.318"),
        ),
        folder: folder.clone(),
        project: project.clone(),
        session,
        resume: false,
        model: model.to_owned(),
        system: SYSTEM.to_owned(),
        mcp_config: json!({"mcpServers": {}}),
        allowed_tools: Vec::new(),
        plugin: Some(repo().join("claude-code-plugin/thalamus")),
        gateway: format!("http://127.0.0.1:{port}"),
        launch_secret: "thalamus-launch-model-limits".to_owned(),
    };
    let mut started = crate::claude_code::process::start(&spec).unwrap();
    let mut lines = tokio::io::BufReader::new(started.stdout).lines();
    write_line(
        &mut started.stdin,
        &crate::claude_code::stream::prompt_line(
            &uuid::Uuid::new_v4().to_string(),
            "[[script:plain]] the model's limits",
            &[],
        ),
    )
    .await;
    next_event(&mut lines, Duration::from_secs(120), |event| {
        event["type"] == "result"
    })
    .await;
    write_line(
        &mut started.stdin,
        &json!({"type": "control_request", "request_id": "limits",
            "request": {"subtype": "get_context_usage"}})
        .to_string(),
    )
    .await;
    let usage = next_event(&mut lines, Duration::from_secs(60), |event| {
        event["type"] == "control_response"
    })
    .await;
    let _ = started.child.start_kill();
    let window = find(&usage, "maxTokens")
        .and_then(Value::as_u64)
        .unwrap_or_else(|| panic!("{model}: get_context_usage named no maxTokens: {usage}"));
    let file = crate::claude_code::process::session_file(&folder, &project, session);
    let journal = std::fs::read_to_string(&file).unwrap();
    let output = journal
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|row| row["type"] == "api-request")
        .filter_map(|row| row["params"]["max_tokens"].as_u64())
        .next_back()
        .unwrap_or_else(|| panic!("{model}: no request journalled its max_tokens"));
    (window, output)
}

/// The host's table of model limits ([`crate::claude_code::host::MODEL_LIMITS`]) is
/// Claude Code 2.1.318's own, for every Claude 5 or later model it names: the window its
/// `get_context_usage` reports and the `max_tokens` its requests carry. A Claude Code that
/// gives other numbers, a pinned version moved included, fails here until the table is
/// read again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.318 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_reports_the_model_limits_the_host_lists() {
    let root = crate::tests::scratch::scratch("real-claude-code-model-limits");
    std::fs::create_dir_all(&root).unwrap();
    let (_standin, port) = standin(&root.join("standin"), &json!({}));
    let mut measured = BTreeMap::new();
    for (model, _, _) in crate::claude_code::host::MODEL_LIMITS {
        measured.insert(
            (*model).to_owned(),
            claude_codes_limits(&root, port, model).await,
        );
    }
    let listed: BTreeMap<String, (u64, u64)> = crate::claude_code::host::MODEL_LIMITS
        .iter()
        .map(|(model, window, output)| ((*model).to_owned(), (*window, *output)))
        .collect();
    assert_eq!(
        listed, measured,
        "the host's model limits (left) differ from Claude Code 2.1.318's own (right)"
    );
}
