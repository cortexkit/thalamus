//! The runner's compaction on real Claude Code 2.1.318: the model limits the host sizes a
//! session's compaction by, and the compaction marker the host has Claude Code write.
use super::*;
use crate::runner::test_providers::{attach_to_runner, Mc};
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
/// module's Claude Code plugin), against the loopback stand-in for Anthropic's API on
/// `port`, takes one prompt, then answers the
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

/// The session's compaction provider's binding: the owner's, as `magic-context` on its
/// `compaction-runner/v1` route.
fn provider(binding: &super::super::Binding) -> super::super::Binding {
    let mut provider = binding.clone();
    provider.role_versions = Some(BTreeMap::from([(
        "compaction-runner".to_owned(),
        "v1".to_owned(),
    )]));
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    provider
}

/// Every entry the provider reads of the session, in full: `(mid, ordinal, part tags)`.
async fn entries_read(rig: &Rig, provider: &super::super::Binding) -> Vec<(String, u64, Vec<u64>)> {
    let page = rig
        .call(
            provider,
            "session.entries",
            json!({"select": {"by": "after"}, "detail": "full"}),
        )
        .await;
    page["entries"]
        .as_array()
        .unwrap_or_else(|| panic!("{page}"))
        .iter()
        .map(|entry| {
            (
                entry["mid"].as_str().unwrap().to_owned(),
                entry["ordinal"].as_u64().unwrap(),
                entry["parts"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter_map(|part| part["tag"].as_u64())
                    .collect(),
            )
        })
        .collect()
}

/// The ids of the runner's own index of the session, oldest first.
async fn indexed(rig: &Rig, binding: &super::super::Binding) -> Vec<String> {
    let read = rig
        .call(
            binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 200}),
        )
        .await;
    entries(&read)
        .iter()
        .map(|entry| entry["mid"].as_str().unwrap().to_owned())
        .collect()
}

/// The raw text of each message of a request body the stand-in recorded, each without a
/// cache marker (`"cache_control":{...}`, which holds no nested object).
fn raw_messages(body: &str) -> Vec<String> {
    #[derive(serde::Deserialize)]
    struct Body {
        messages: Vec<Box<serde_json::value::RawValue>>,
    }
    let body: Body = serde_json::from_str(body).unwrap();
    body.messages
        .iter()
        .map(|message| {
            let mut text = message.get().to_owned();
            while let Some(at) = text.find(",\"cache_control\":{") {
                let end = at + text[at..].find('}').unwrap() + 1;
                text.replace_range(at..end, "");
            }
            text
        })
        .collect()
}

/// The raw bodies of the main requests the stand-in received, in order.
fn raw_bodies(rig: &Rig) -> Vec<String> {
    std::fs::read_to_string(rig.out.join("requests.jsonl"))
        .unwrap_or_default()
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|entry| entry["kind"] == "main")
        .filter_map(|entry| entry["body"].as_str().map(str::to_owned))
        .collect()
}

/// Wait until the session file holds a compaction marker Claude Code wrote, and answer
/// its rows.
async fn marker_rows(rig: &Rig, reference: &str) -> Vec<Value> {
    let session = rig.runner.session(reference).unwrap().unwrap();
    let handle = session.host.unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    loop {
        let rows = super::super::host::Host::transcript(&*rig.host, &session.key, &handle.id)
            .await
            .unwrap();
        if rows.iter().any(|row| row["type"] == "compaction") {
            return rows;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "Claude Code wrote no marker: {rows:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// With a stand-in compaction provider, a view with a cut makes the host write the
/// runner's marker, `/compact <marker>`, and Claude Code stores the boundary and the
/// marker's row, which the runner then counts as written. Claude Code's next request
/// starts from the marker, yet the session's history and the runner's index run on from
/// the entries before it with the same ids, ordinals and part numbers, also after a
/// module restart and a `--resume`. What the marker cut off is served in the bytes Claude
/// Code sent those messages in, and each message of the request after the marker, with
/// those put back, is known as its entry.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.318 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_writes_the_runners_marker_and_numbers_on_across_it() {
    let mut rig = Rig::start("real-claude-code-compaction").await;
    let mc = Arc::new(Mc::default());
    attach_to_runner(&rig.runner, &rig.store, &mc);
    rig.host.set_renders_compaction(true);
    let binding = rig.binding("cc-compaction");
    let reference = binding.session_ref().unwrap();
    let provider = provider(&binding);
    let mut managed = plan();
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    for (n, prompt) in [
        "[[script:cc-echo]] call echo first",
        "[[script:plain]] a second turn",
        "[[script:plain]] a third turn",
    ]
    .iter()
    .enumerate()
    {
        let mut send = json!({"prompt": prompt, "send_id": format!("before-{n}")});
        if n == 0 {
            send["model"] = model();
            send["plan"] = managed.clone();
        }
        let status = rig.turn(&binding, send).await;
        assert_eq!(status["state"], "completed", "{prompt}: {status}");
    }
    // The gateway, which asks for each request's step, isn't in this rig's path: the
    // steps are asked for here. The first sets the provider up.
    let step = rig
        .host
        .compaction_step(&reference, rig.runner.now())
        .await
        .unwrap();
    assert!(step.is_some(), "the session's step has a plan");
    assert!(!mc.calls_to("compaction.setup").is_empty());
    let before = entries_read(&rig, &provider).await;
    assert_eq!(before.len(), 9, "{before:?}");
    let index_before = indexed(&rig, &binding).await;
    assert_eq!(
        index_before,
        before
            .iter()
            .map(|entry| entry.0.clone())
            .collect::<Vec<_>>()
    );
    // A view cutting through the first prompt; the next step applies it.
    use cortexkit_role_compaction::view::{Edit, EditOp, View};
    let cut = before[0].0.clone();
    let view = View::seal(
        1,
        vec![Edit::new(
            1,
            EditOp::Cut {
                through: cut.clone(),
            },
        )],
    );
    let accepted = rig
        .call(&provider, "session.apply_view", json!({"view": view}))
        .await;
    assert_eq!(accepted["answer"], "accepted", "{accepted}");
    rig.host
        .compaction_step(&reference, rig.runner.now())
        .await
        .unwrap();
    assert_eq!(
        rig.runner.compaction_cut(&reference).unwrap(),
        Some(cut.clone())
    );

    // The next notice finds the marker due and has the host write it at once.
    rig.runner.compaction_notify(&reference).await.unwrap();
    let compaction = rig.runner.compaction().unwrap();
    let asked = compaction
        .sessions
        .awaited_marker(&reference)
        .unwrap()
        .expect("the runner asked for a marker");
    let rows = marker_rows(&rig, &reference).await;
    let marker = crate::claude_code::journal::marker::text(&asked.id, asked.checkpoint);
    let written: Vec<&Value> = rows
        .iter()
        .filter(|row| row["type"] == "compaction")
        .collect();
    assert_eq!(written.len(), 1, "{rows:?}");
    assert_eq!(written[0]["marker"], marker);
    let arced: Vec<crate::runner::store::harness_content::Row> =
        rows.iter().cloned().map(Arc::new).collect();
    assert_eq!(
        super::super::host::Host::written_markers(&*rig.host, &arced),
        std::slice::from_ref(&asked.id)
    );
    // Claude Code stored the boundary, then the marker's own row holding exactly the
    // marker, then the command's records; no model request was made for it.
    let session = rig.runner.session(&reference).unwrap().unwrap();
    let file = std::fs::read_to_string(match &session.content {
        Some(crate::runner::store::harness_content::ContentLocator::ClaudeCode {
            file, ..
        }) => file.clone(),
        other => panic!("no session file: {other:?}"),
    })
    .unwrap();
    let lines: Vec<Value> = file
        .lines()
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect();
    let at = lines
        .iter()
        .position(|line| line["subtype"] == "compact_boundary")
        .expect("a boundary row");
    assert_eq!(lines[at + 1]["parentUuid"], lines[at]["uuid"]);
    assert_eq!(lines[at + 1]["message"]["content"], marker);
    let requests_before = raw_bodies(&rig).len();
    assert_eq!(requests_before, 4, "the compaction asked the model nothing");
    // The next notice counts the marker written.
    rig.runner.compaction_notify(&reference).await.unwrap();
    assert_eq!(
        compaction.sessions.awaited_marker(&reference).unwrap(),
        None
    );

    // A turn after the marker: Claude Code sends the merged marker message first.
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:plain]] after the marker", "send_id": "after-0"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let bodies = raw_bodies(&rig);
    let after: Value = serde_json::from_str(bodies.last().unwrap()).unwrap();
    let first = &after["messages"][0];
    assert_eq!(
        first["content"][0]["text"],
        format!("{marker}\n"),
        "{first}"
    );
    let blocks = first["content"].as_array().unwrap();
    // The records exactly as the measurements quote them (the twelve spaces before each
    // command line, the space after `Compacted`), which both the journal's matcher and the
    // gateway's take off; then the prompt.
    let texts: Vec<&str> = blocks
        .iter()
        .map(|block| block["text"].as_str().unwrap())
        .collect();
    assert_eq!(
        texts,
        [
            format!("{marker}\n").as_str(),
            "<local-command-caveat>The command below was run directly in Claude Code, not sent to you as a request, and its output goes straight to the user. It's recorded here as context for later messages.</local-command-caveat>\n",
            format!("<command-name>/compact</command-name>\n            <command-message>compact</command-message>\n            <command-args>{marker}</command-args>\n").as_str(),
            "<local-command-stdout>Compacted </local-command-stdout>\n",
            "[[script:plain]] after the marker",
        ],
        "{first}"
    );
    let (split, skip) = crate::claude_code::journal::marker::split(blocks).unwrap_or_else(|| {
        panic!("the records Claude Code merged aren't the measured ones: {first}")
    });
    assert_eq!(split, marker);

    // The history and the runner's index run on from what they held.
    let now = entries_read(&rig, &provider).await;
    assert_eq!(
        now[..before.len()],
        before[..],
        "the entries before the marker kept their numbers"
    );
    assert_eq!(now.len(), before.len() + 3, "{now:?}");
    assert_eq!(now[before.len()].1, before.len() as u64 + 1);
    let index_now = indexed(&rig, &binding).await;
    assert_eq!(index_now[..index_before.len()], index_before[..]);
    assert_eq!(
        index_now,
        now.iter().map(|entry| entry.0.clone()).collect::<Vec<_>>()
    );
    // Each answer carries the view the request before it was rendered under: none for the
    // answers before the first step, view 1 for the one after the step that applied it.
    let page = rig
        .call(
            &provider,
            "session.entries",
            json!({"select": {"by": "after"}, "detail": "full"}),
        )
        .await;
    let replies: Vec<&Value> = page["entries"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|entry| entry["role"] == "assistant")
        .collect();
    assert!(replies[0].get("generated_under").is_none(), "{page}");
    assert_eq!(
        replies.last().unwrap()["generated_under"]["version"],
        1,
        "{page}"
    );

    // What the marker cut off, from the view's cut to the marker, in the bytes Claude Code
    // sent each message in before: every one of them that a request carried before its
    // last message is found there exactly.
    let cut_off = rig
        .host
        .marker_messages(
            &reference,
            &crate::claude_code::host::WrittenMarker {
                id: asked.id.clone(),
                checkpoint: asked.checkpoint,
            },
        )
        .await
        .unwrap();
    assert_eq!(cut_off.len(), before.len() - 1);
    let sent: Vec<Vec<String>> = bodies[..requests_before]
        .iter()
        .map(|body| raw_messages(body))
        .collect();
    let non_last: Vec<&String> = sent
        .iter()
        .flat_map(|messages| &messages[..messages.len() - 1])
        .collect();
    let mut verified = 0;
    for (at, bytes) in cut_off.iter().enumerate() {
        let text = String::from_utf8(bytes.clone()).unwrap();
        // The last prompt before the marker went only last, and its answer never.
        if at + 2 >= cut_off.len() {
            continue;
        }
        assert!(
            non_last.contains(&&text),
            "message {at} isn't in the bytes Claude Code sent it in: {text}\nsent: {non_last:#?}"
        );
        verified += 1;
    }
    assert_eq!(verified, cut_off.len() - 2);

    // The request after the marker, with what the marker cut off put back and the marker
    // and its records taken off: each message is known as its entry, in order.
    let mut hashes: Vec<String> = cut_off
        .iter()
        .map(|bytes| {
            crate::claude_code::journal::message_hash(&serde_json::from_slice(bytes).unwrap())
        })
        .collect();
    hashes.push(crate::claude_code::journal::message_hash(
        &json!({"role": "user", "content": blocks[skip..].to_vec()}),
    ));
    for message in &after["messages"].as_array().unwrap()[1..] {
        hashes.push(crate::claude_code::journal::message_hash(message));
    }
    let known = rig.host.known_messages(&reference, &hashes).await.unwrap();
    let ordinals: Vec<Option<u64>> = known
        .iter()
        .map(|known| known.as_ref().map(|known| known.ordinal))
        .collect();
    assert_eq!(
        ordinals,
        (2..2 + hashes.len() as u64).map(Some).collect::<Vec<_>>(),
        "{known:?}"
    );
    for (known, entry) in known.iter().zip(&now[1..]) {
        assert_eq!(known.as_ref().unwrap().mid, entry.0);
    }

    // A module restart, and a turn on the resumed process: the entries keep their numbers.
    rig.restart().await;
    attach_to_runner(&rig.runner, &rig.store, &mc);
    rig.host.set_renders_compaction(true);
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:plain]] after the restart", "send_id": "after-1"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let resumed = entries_read(&rig, &provider).await;
    assert_eq!(
        resumed[..now.len()],
        now[..],
        "the entries kept their numbers"
    );
    assert_eq!(resumed.len(), now.len() + 2, "{resumed:?}");
    let resumed_body: Value = serde_json::from_str(raw_bodies(&rig).last().unwrap()).unwrap();
    assert_eq!(
        resumed_body["messages"][0]["content"][0]["text"],
        format!("{marker}\n"),
        "the resumed process starts from the marker"
    );
    let index_resumed = indexed(&rig, &binding).await;
    assert_eq!(
        index_resumed,
        resumed
            .iter()
            .map(|entry| entry.0.clone())
            .collect::<Vec<_>>()
    );
}
