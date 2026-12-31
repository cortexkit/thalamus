//! The runner's compaction on real Claude Code: the model limits the host sizes a
//! session's compaction by, the compaction marker the host has Claude Code write, and the
//! module's gateway rendering every model request from the session's compaction view across a
//! marker, a module restart and a `--resume`, refusing what it can't render, and leaving a
//! session whose plan names no compaction provider as it was.
use super::*;
use crate::claude_code::process::{ChildStdin, ChildStdout};

#[path = "compaction/host_rows.rs"]
mod host_rows;
use crate::runner::test_providers::{attach_to_runner, Mc};
use std::collections::BTreeMap;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

/// Wait up to `wait` for the next stdout event of `lines` that `wanted` takes.
async fn next_event(
    lines: &mut tokio::io::Lines<tokio::io::BufReader<ChildStdout>>,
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
async fn write_line(stdin: &mut ChildStdin, line: &str) {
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
                .expect("Set THALAMUS_CLAUDE_CODE_BIN to the executable staged by probes/claude-code-linux/fetch.sh."),
        ),
        folder: folder.clone(),
        project: project.clone(),
        session,
        resume: false,
        resume_interrupted_turn: false,
        viewed: false,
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
    #[cfg(unix)]
    let _ = started.child.start_kill();
    #[cfg(windows)]
    let _ = started.child.stop(move || drop(started.stdin)).await;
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
/// The Claude 5 and later models that the program `bytes` names, by their full ids. What follows
/// an id there can be a date or, without a gap, the program's next word.
fn models_named_in(bytes: &[u8]) -> std::collections::BTreeSet<String> {
    let mut named = std::collections::BTreeSet::new();
    for family in ["fable", "haiku", "mythos", "opus", "sonnet"] {
        let start = format!("claude-{family}-");
        for at in 0..bytes.len().saturating_sub(start.len()) {
            if !bytes[at..].starts_with(start.as_bytes()) {
                continue;
            }
            let digit = |place: usize| {
                let found = bytes.get(at + start.len() + place).copied();
                found.filter(u8::is_ascii_digit).map(char::from)
            };
            let minor = (bytes.get(at + start.len() + 1) == Some(&b'-') && digit(3).is_none())
                .then(|| digit(2))
                .flatten();
            match (digit(0), minor) {
                (Some(major @ '5'..='9'), Some(minor)) => {
                    named.insert(format!("{start}{major}-{minor}"));
                }
                (Some(major @ '5'..='9'), None) if digit(1).is_none() => {
                    named.insert(format!("{start}{major}"));
                }
                _ => {}
            }
        }
    }
    named
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_reports_the_model_limits_the_host_lists() {
    let root = crate::tests::scratch::scratch("real-claude-code-model-limits");
    std::fs::create_dir_all(&root).unwrap();
    let program = std::fs::read(std::env::var_os("THALAMUS_CLAUDE_CODE_BIN").unwrap()).unwrap();
    let limits = crate::claude_code::host::MODEL_LIMITS;
    assert_eq!(
        models_named_in(&program),
        limits.iter().map(|(id, _, _)| (*id).to_owned()).collect(),
        "Claude Code names other models (left) than the host's table (right): a chat can't change \
         to Claude Code with a model that the table lacks"
    );
    let (_standin, port) = standin(&root.join("standin"), &json!({}));
    let mut measured = BTreeMap::new();
    for (model, _, _) in limits {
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
pub(super) fn provider(binding: &super::super::Binding) -> super::super::Binding {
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
pub(super) fn raw_bodies(rig: &Rig) -> Vec<String> {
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
pub(super) async fn marker_rows(rig: &Rig, reference: &str) -> Vec<Value> {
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

/// The marker Claude Code wrote among `rows`, the session's transcript: the one
/// compaction row's marker, read back into its id and numbering checkpoint.
pub(super) fn written_marker(rows: &[Value]) -> crate::claude_code::gateway::WrittenMarker {
    let written: Vec<&str> = rows
        .iter()
        .filter(|row| row["type"] == "compaction")
        .filter_map(|row| row["marker"].as_str())
        .collect();
    assert_eq!(written.len(), 1, "{rows:?}");
    let (id, checkpoint) = written[0]
        .strip_prefix("<thalamus-marker id=\"")
        .and_then(|rest| rest.strip_suffix("\"/>"))
        .and_then(|rest| rest.split_once("\" checkpoint=\""))
        .unwrap_or_else(|| panic!("not a marker the runner writes: {}", written[0]));
    let marker = crate::claude_code::gateway::WrittenMarker {
        id: id.to_owned(),
        checkpoint: checkpoint.parse().unwrap(),
    };
    assert_eq!(
        crate::claude_code::journal::marker::text(&marker.id, marker.checkpoint),
        written[0]
    );
    marker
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
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_writes_the_runners_marker_and_numbers_on_across_it() {
    let mut rig = Rig::start("real-claude-code-compaction").await;
    let mc = Arc::new(Mc::default());
    attach_to_runner(&rig.runner, &rig.store, &mc);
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
        .compaction_step(
            &reference,
            rig.runner.now(),
            crate::runner::ThinkingMode::Adaptive,
            None,
        )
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
        .compaction_step(
            &reference,
            rig.runner.now(),
            crate::runner::ThinkingMode::Adaptive,
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        rig.runner.compaction_cut(&reference).unwrap(),
        Some(cut.clone())
    );

    // The next notice finds the marker due and has the host write it at once. (The pass
    // that reads Claude Code's marker rows may count it written before this reads what the
    // runner awaits, so the marker is read from the rows.)
    rig.runner.compaction_notify(&reference).await.unwrap();
    let compaction = rig.runner.compaction().unwrap();
    let rows = marker_rows(&rig, &reference).await;
    let asked = written_marker(&rows);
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
            &crate::claude_code::gateway::WrittenMarker {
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

/// The stand-in's plans for the tests below: `cc-turn-<n>` answers `Turn <n> answered.`, so
/// no two answers of a session are alike.
fn turn_plans() -> Value {
    let plans: serde_json::Map<String, Value> = (1..=9)
        .map(|n| {
            (
                format!("cc-turn-{n}"),
                json!([{"text": format!("Turn {n} answered.")}]),
            )
        })
        .collect();
    Value::Object(plans)
}

/// The raw bodies of the main requests the stand-in received, from the `from`th on.
fn bodies_from(rig: &Rig, from: usize) -> Vec<String> {
    raw_bodies(rig).split_off(from)
}

/// `body` without its messages and with the billing header's suffix (the three hex
/// characters after the accepted `cc_version`, which Claude Code derives from its first
/// message) written as `xxx`: what two requests of one session share apart from their
/// messages.
fn outside_messages(body: &str, version: &str) -> String {
    #[derive(serde::Deserialize)]
    struct Body<'a> {
        #[serde(borrow)]
        messages: &'a serde_json::value::RawValue,
    }
    let messages = serde_json::from_str::<Body>(body).unwrap().messages.get();
    let mut out = body.replacen(messages, "[]", 1);
    let version = format!("cc_version={version}.");
    let mut from = 0;
    while let Some(at) = out[from..].find(&version) {
        let start = from + at + version.len();
        out.replace_range(start..start + 3, "xxx");
        from = start + 3;
    }
    out
}

#[test]
fn outside_messages_excludes_only_messages_and_the_tested_billing_suffix() {
    let body = |version: &str, suffix: &str, tail: &str, model: &str| {
        format!(
            r#"{{"messages":[{{"role":"user","content":"{suffix}"}}],"system":[{{"type":"text","text":"x-anthropic-billing-header: cc_version={version}.{suffix}; cc_entrypoint={tail};"}}],"model":"{model}"}}"#,
        )
    };
    for version in ["2.1.330", "2.1.331", "2.1.332", "2.1.335"] {
        let outside =
            |suffix, tail, model| outside_messages(&body(version, suffix, tail, model), version);
        let before = outside("985", "sdk-cli", "m");
        assert_eq!(before, outside("242", "sdk-cli", "m"));
        assert!(before.contains(&format!("cc_version={version}.xxx")));
        assert_ne!(before, outside("242", "other", "m"));
        assert_ne!(before, outside("242", "sdk-cli", "other"));
        assert_ne!(
            before,
            outside_messages(&body("0.0.0", "242", "sdk-cli", "m"), version)
        );
    }
}

/// The request's bytes up to and with the first cache marker on its messages: the prefix
/// the provider's cache holds at the end of the view's settled part.
fn settled_prefix(body: &str) -> &str {
    let messages = body.find(r#""messages":["#).unwrap();
    let marker = messages + body[messages..].find(r#""cache_control""#).unwrap();
    let end = marker + body[marker..].find('}').unwrap() + 1;
    &body[..end]
}

/// The first message at which `later` doesn't start with `earlier`'s messages but its
/// newest, each without cache markers ([`raw_messages`]); `None` when it does.
fn prefix_break(earlier: &str, later: &str) -> Option<(usize, String, String)> {
    let (earlier, later) = (raw_messages(earlier), raw_messages(later));
    let kept = earlier.len() - 1;
    (0..kept).find_map(|at| {
        let was = earlier[at].clone();
        let now = later.get(at).cloned().unwrap_or_default();
        (was != now).then_some((at, was, now))
    })
}

/// Panic naming the first message `later` changed of `earlier`'s, but its newest.
fn assert_prefix_holds(earlier: &str, later: &str, when: &str) {
    if let Some((at, was, now)) = prefix_break(earlier, later) {
        panic!("{when}: message {at} changed\n was: {was}\n now: {now}");
    }
    assert_eq!(
        outside_messages(earlier, real_claude_version()),
        outside_messages(later, real_claude_version()),
        "{when}: the request changed outside its messages"
    );
}

/// The texts of a request's message, as the model reads them: string content, or each
/// text block's text and each tool result's text.
pub(super) fn texts_of(message: &Value) -> Vec<String> {
    match &message["content"] {
        Value::String(text) => vec![text.clone()],
        Value::Array(blocks) => blocks
            .iter()
            .flat_map(|block| match block["type"].as_str() {
                Some("text") => vec![block["text"].as_str().unwrap_or_default().to_owned()],
                Some("tool_result") => texts_of(block),
                _ => Vec::new(),
            })
            .collect(),
        _ => Vec::new(),
    }
}

/// The session's entries page in full, as the provider reads it.
async fn full_page(rig: &Rig, provider: &super::super::Binding) -> Value {
    rig.call(
        provider,
        "session.entries",
        json!({"select": {"by": "after"}, "detail": "full"}),
    )
    .await
}

/// Write `page` as `<name>.json` into the folder `THALAMUS_CC_ENTRIES_OUT` names, when it
/// names one: sample pages of a real session for a provider to decode.
fn keep_sample(name: &str, page: &Value) {
    let Some(folder) = std::env::var_os("THALAMUS_CC_ENTRIES_OUT") else {
        return;
    };
    let folder = PathBuf::from(folder);
    std::fs::create_dir_all(&folder).unwrap();
    std::fs::write(
        folder.join(format!("{name}.json")),
        serde_json::to_string_pretty(page).unwrap() + "\n",
    )
    .unwrap();
}

/// Wait until the provider has received a notice whose conditions `wanted` takes, and
/// answer its params.
async fn notice_where(mc: &Mc, wanted: impl Fn(&Value) -> bool) -> Value {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        if let Some(notice) = mc
            .calls_to("compaction.notice")
            .into_iter()
            .rev()
            .find(|call| wanted(&call["params"]["conditions"]))
        {
            return notice["params"].clone();
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "no such notice: {:?}",
            mc.calls_to("compaction.notice")
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// The body of the newest request of session `reference` that the gateway forwarded, as
/// Claude Code wrote it apart from tool names, with Claude Code's own name for the plan's
/// tool put back: the request byte for byte as Claude Code sent it.
fn as_claude_code_sent(reference: &str) -> String {
    let forwarded = crate::claude_code::gateway::FORWARDED
        .lock()
        .unwrap()
        .iter()
        .rfind(|(session, _, _)| session == reference)
        .map(|(_, written, _)| String::from_utf8(written.clone()).unwrap())
        .expect("the gateway forwarded a request of the session");
    forwarded.replace(r#""name":"echo""#, r#""name":"mcp__thalamus__echo""#)
}

/// What the gateway answered a request.
struct Answered {
    status: u16,
    headers: hyper::HeaderMap,
    body: String,
}

/// Send `body` to the gateway at `base` as a main-thread request of the Claude Code
/// session `claude_session`, under its launch's key, with the headers the stand-in last
/// received from the gateway for it (those that aren't the gateway's own).
async fn send_as_claude_code(rig: &Rig, base: &str, claude_session: &str, body: &str) -> Answered {
    use http_body_util::BodyExt;
    let hosted = crate::claude_code::gateway::GatewaySessions::session(&*rig.host, claude_session)
        .expect("the session is hosted");
    let received: Value = std::fs::read_to_string(rig.out.join("requests.jsonl"))
        .unwrap()
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .rfind(|entry| entry["kind"] == "main")
        .expect("the stand-in received a main request");
    let client = hyper_util::client::legacy::Client::builder(hyper_util::rt::TokioExecutor::new())
        .build_http::<http_body_util::Full<bytes::Bytes>>();
    let mut request = hyper::Request::builder()
        .method(hyper::Method::POST)
        .uri(format!("{base}/v1/messages"));
    for (name, value) in received["headers"].as_object().unwrap() {
        if matches!(
            name.as_str(),
            "host"
                | "content-length"
                | "connection"
                | "x-api-key"
                | "authorization"
                | crate::claude_code::gateway::SESSION_HEADER
        ) {
            continue;
        }
        request = request.header(name, value.as_str().unwrap());
    }
    let request = request
        .header("x-api-key", hosted.launch_secret.expose())
        .header(crate::claude_code::gateway::SESSION_HEADER, claude_session)
        .body(http_body_util::Full::new(bytes::Bytes::from(
            body.to_owned(),
        )))
        .unwrap();
    let response = client.request(request).await.unwrap();
    let (parts, answer) = response.into_parts();
    Answered {
        status: parts.status.as_u16(),
        headers: parts.headers,
        body: String::from_utf8(answer.collect().await.unwrap().to_bytes().to_vec()).unwrap(),
    }
}

/// Run one turn of `binding`'s session, which must end `completed`.
/// Its first request found the run's prompt in the session file before it went out, as
/// the gateway asks the host to before a run's first request: the runner kept that
/// request as the run's first, which it does only then (a request that waited in vain
/// goes out without the run's plan-change check).
async fn turn_started_in_time(rig: &Rig, binding: &super::super::Binding, send: Value) {
    let run = rig.start_run(binding, send.clone()).await;
    let status = settle(&rig.runner, binding, &run, 120).await;
    assert_eq!(status["state"], "completed", "{send}: {status}");
    let session = rig
        .runner
        .session(&binding.session_ref().unwrap())
        .unwrap()
        .unwrap();
    let kept = session
        .change
        .last_request
        .as_ref()
        .and_then(|mark| mark.run_id.clone());
    assert_eq!(
        kept.as_deref(),
        run.as_str(),
        "{send}: the run's first request went out before its prompt was found in the session file"
    );
}

/// Build step C of the design, on real Claude Code 2.1.318 behind the module's gateway,
/// with the stand-in compaction provider:
///
/// - Setup goes out at the session's first request, naming the model's limits, the rules
///   of a Claude 5 model, anchored views and OpenCode 2 for the provider's children; every
///   request under no view starts with the request before it, part numbers and all.
/// - A view with two summary inserts, a cut, a dropped text and a replaced tool output
///   applies at the next run's first request, and each request of that run renders from
///   it: the summary first, nothing up to the cut, the drop and the replacement in place,
///   the bytes up to the settled part's cache marker unchanged within the run.
/// - The marker is written through `/compact` and recognised. The request after it is,
///   byte for byte, the request before it with its newest message and what came after,
///   apart from the billing header's suffix: the gateway puts back what the marker cut.
/// - A module restart and `--resume`: the resumed Claude Code starts from the marker, and
///   the gateway's request holds the one before the restart the same way. Entries keep
///   their ids, ordinals and part numbers throughout; every answer and notice names the
///   view its request was rendered under, and pages carry Claude 5 token counts.
/// - Fail-closed: the last request Claude Code sent, sent again with a message the session
///   never held, or with the marker's records in another shape, is refused with an error
///   Claude Code doesn't retry, and the stand-in model receives nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_renders_each_request_from_its_view_across_a_marker_and_a_resume() {
    use cortexkit_role_compaction::read::Role;
    use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
    let mut plans = turn_plans();
    plans["cc-view-refusals"] = json!([{
        "text": "Held answer.", "hold": 120, "hold_file": "{out}/release-view-refusals"
    }]);
    let mut rig = Rig::start_with("real-claude-code-compaction-view", None, &plans).await;
    let mc = Arc::new(Mc::default());
    attach_to_runner(&rig.runner, &rig.store, &mc);
    let gateway = rig.through_gateway().await;
    let binding = rig.binding("cc-view");
    let reference = binding.session_ref().unwrap();
    let provider = provider(&binding);
    let mut managed = plan();
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});

    // Three turns under no view: a plain one, a tool turn, a plain one.
    let first_request = raw_bodies(&rig).len();
    for (n, prompt) in [
        "[[script:cc-turn-1]] the first turn",
        "[[script:cc-echo]] call echo",
        "[[script:cc-turn-3]] the third turn",
    ]
    .iter()
    .enumerate()
    {
        let mut send = json!({"prompt": prompt, "send_id": format!("view-{n}")});
        if n == 0 {
            send["model"] = model();
            send["plan"] = managed.clone();
        }
        turn_started_in_time(&rig, &binding, send).await;
    }

    // Setup went out with the session's first request.
    let setups = mc.calls_to("compaction.setup");
    assert!(!setups.is_empty(), "no Setup");
    let setup = &setups[0]["params"];
    eprintln!("Setup: {setup}");
    assert_eq!(
        setup["model"],
        json!({"provider": "anthropic", "model": "claude-haiku-5-5"}),
        "{setup}"
    );
    assert_eq!(setup["context_window"], 1_000_000, "{setup}");
    assert_eq!(setup["output_reserve"], 128_000, "{setup}");
    assert_eq!(
        setup["rules"],
        json!({"signed_parts": "bound", "history_edit_cost": "suffix"}),
        "{setup}"
    );
    assert_eq!(setup["view_anchor"], true, "{setup}");
    assert!(setup.get("child_harness").is_none(), "{setup}");

    // Every request was rendered from a step: numbered, and each holds the one before it.
    let unviewed = bodies_from(&rig, first_request);
    assert_eq!(unviewed.len(), 4, "a request per step");
    let first: Value = serde_json::from_str(&unviewed[0]).unwrap();
    let opening = texts_of(&first["messages"][0]);
    let first_tag = super::attest::tag_in(&first, "the first turn");
    eprintln!("the first request's first message: {opening:?}");
    assert!(
        opening
            .iter()
            .any(|text| text.starts_with('\u{a7}') && text.contains("the first turn")),
        "the prompt isn't numbered: {opening:?}"
    );
    for pair in unviewed.windows(2) {
        assert_prefix_holds(&pair[0], &pair[1], "under no view");
    }

    // The entries as the provider reads them: a tool part, counts under the model's
    // Claude 5 family (cortexkit-tokens counts Haiku 5.5 under `claude-v5-sonnet/1`, as a
    // stand-in), and no view.
    let page = full_page(&rig, &provider).await;
    let family = crate::neutral::counts::TokenFamily::for_model(
        &cortexkit_role_compaction::setup::ModelRef::new("anthropic", "claude-haiku-5-5"),
    );
    assert!(family.label.starts_with("claude-v5"), "{}", family.label);
    assert_eq!(page["token_family"], family.label.as_str(), "{page}");
    assert_eq!(page["token_family_exact"], family.exact, "{page}");
    let entries = page["entries"].as_array().unwrap().clone();
    assert_eq!(entries.len(), 9, "{page}");
    let call = entries
        .iter()
        .find(|entry| {
            entry["parts"]
                .as_array()
                .unwrap()
                .iter()
                .any(|part| part["kind"] == "tool")
        })
        .unwrap_or_else(|| panic!("no tool part: {page}"))
        .clone();
    let tool = call["parts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|part| part["kind"] == "tool")
        .unwrap()
        .clone();
    let text = call["parts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|part| part["kind"] == "text")
        .unwrap()
        .clone();
    assert!(
        text["tokens"]["count"].as_u64() > Some(0),
        "an uncounted text part: {call}"
    );
    let before = entries_read(&rig, &provider).await;
    let notice = notice_where(&mc, |conditions| {
        conditions["last_prompt_tokens"].as_u64() > Some(0)
    })
    .await;
    assert_eq!(notice["conditions"]["last_prompt_view"], 0, "{notice}");

    // The provider's view: two summary messages at the start, a cut through the first
    // turn's answer, the call's own text dropped and its output replaced.
    let through = entries[2]["mid"].as_str().unwrap().to_owned();
    assert_eq!(entries[2]["role"], "assistant", "{page}");
    let call_mid = call["mid"].as_str().unwrap().to_owned();
    let view = View::seal(
        1,
        vec![
            Edit::new(
                1,
                EditOp::Insert {
                    at: InsertAt::Start,
                    message: InsertedMessage::new(
                        "head-1",
                        Role::User,
                        vec!["HEAD_ONE: what the first turn did.".into()],
                    ),
                },
            ),
            Edit::new(
                1,
                EditOp::Insert {
                    at: InsertAt::Start,
                    message: InsertedMessage::new(
                        "head-2",
                        Role::User,
                        vec!["HEAD_TWO: what it left to do.".into()],
                    ),
                },
            ),
            Edit::new(
                1,
                EditOp::Cut {
                    through: through.clone(),
                },
            ),
            Edit::new(
                1,
                EditOp::Drop {
                    mid: call_mid.clone(),
                    part: Some(text["id"].as_str().unwrap().into()),
                },
            ),
            Edit::new(
                1,
                EditOp::Replace {
                    mid: call_mid.clone(),
                    part: tool["id"].as_str().unwrap().into(),
                    field: "output".into(),
                    value: json!("ECHO_TRIMMED"),
                    expect: tool["digest"].as_str().unwrap().into(),
                },
            ),
        ],
    );
    let accepted = rig
        .call(&provider, "session.apply_view", json!({"view": view}))
        .await;
    assert_eq!(accepted["answer"], "accepted", "{accepted}");

    // A tool turn under the view: both its requests render from it.
    let viewed_from = raw_bodies(&rig).len();
    turn_started_in_time(
        &rig,
        &binding,
        json!({"prompt": "[[script:cc-echo]] the fourth turn", "send_id": "view-3"}),
    )
    .await;
    let viewed = bodies_from(&rig, viewed_from);
    assert_eq!(viewed.len(), 2, "the call and the answer after its result");
    let request: Value = serde_json::from_str(&viewed[0]).unwrap();
    let messages = request["messages"].as_array().unwrap();
    eprintln!(
        "the first request under the view: {:?}",
        messages
            .iter()
            .map(|message| (message["role"].clone(), texts_of(message)))
            .collect::<Vec<_>>()
    );
    // The summary first, as two user messages, then the window's first message, the tool
    // turn's prompt: user, user, user.
    let heads: Vec<Vec<String>> = messages[..2].iter().map(texts_of).collect();
    assert!(
        heads
            .iter()
            .any(|texts| texts.concat().contains("HEAD_ONE"))
            && heads
                .iter()
                .any(|texts| texts.concat().contains("HEAD_TWO")),
        "{heads:?}"
    );
    for message in &messages[..3] {
        assert_eq!(message["role"], "user", "{request}");
    }
    assert!(
        texts_of(&messages[2])
            .concat()
            .contains("[[script:cc-echo]] call echo"),
        "{request}"
    );
    let all = request["messages"].to_string();
    assert!(
        !all.contains("[[script:cc-turn-1]]"),
        "the cut reached the model"
    );
    assert!(
        !all.contains("Turn 1 answered."),
        "the cut reached the model"
    );
    let page = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal":1,"limit":100,"include_display_facts":true}),
        )
        .await;
    let rows = page["messages"].as_array().unwrap();
    let first_prompt = rows
        .iter()
        .find(|row| row["role"] == "user" && row["message"].to_string().contains("the first turn"))
        .unwrap();
    let citing_key = rows
        .iter()
        .rev()
        .flat_map(|row| row["tool_calls"].as_array().into_iter().flatten())
        .find_map(|call| call["call_key"].as_str())
        .expect("a call made under the applied view");
    let refused = rig
        .runner
        .dispatch(
            &binding,
            &serde_json::to_vec(
                &json!({"method":"session.read","params":{"tag":first_tag,"call_key":citing_key}}),
            )
            .unwrap(),
        )
        .await
        .unwrap_err();
    assert_eq!(refused.code, "unknown_tag", "{refused:?}");
    let history = rig
        .call(
            &binding,
            "session.read",
            json!({"tag":first_tag,"call_key":citing_key,"window":"history"}),
        )
        .await;
    assert_eq!(history, json!({"entry":first_prompt,"part":0}));
    if let Some(folder) = std::env::var_os("THALAMUS_TAG_READ_HISTORY_SAMPLES") {
        let describe = rig.call(&binding, "role.describe", json!({})).await;
        std::fs::write(
            std::path::PathBuf::from(folder).join("role-describe-claude-code.json"),
            serde_json::to_string_pretty(&describe).unwrap() + "\n",
        )
        .unwrap();
    }
    assert!(
        all.contains("ECHO_TRIMMED"),
        "the replacement isn't in place"
    );
    assert!(
        !all.contains("echo: hi"),
        "the replaced output reached the model"
    );
    let call_message = &messages[3];
    assert_eq!(call_message["role"], "assistant", "{request}");
    assert!(
        call_message["content"]
            .as_array()
            .unwrap()
            .iter()
            .all(|block| block["type"] == "tool_use"),
        "the dropped text reached the model: {call_message}"
    );
    // Within the run, the bytes up to the settled part's cache marker don't change; the
    // second request holds the first.
    assert_eq!(settled_prefix(&viewed[0]), settled_prefix(&viewed[1]));
    assert_prefix_holds(&viewed[0], &viewed[1], "within the run");
    let notice = notice_where(&mc, |conditions| conditions["last_prompt_view"] == 1).await;
    assert!(
        notice["conditions"]["last_prompt_tokens"].as_u64() > Some(0),
        "{notice}"
    );
    let with_view = full_page(&rig, &provider).await;
    keep_sample("1-view-applied-with-tool-parts", &with_view);
    let replies: Vec<&Value> = with_view["entries"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|entry| entry["role"] == "assistant")
        .collect();
    assert_eq!(
        replies.last().unwrap()["generated_under"]["version"],
        1,
        "{with_view}"
    );

    // The marker, with nothing but the session's own writes driving it: the answer's
    // write sends the provider its notice, which finds the marker due at the view's cut
    // and has the host write it at once; the pass reading Claude Code's marker rows
    // sends the next, which counts it written.
    let rows = marker_rows(&rig, &reference).await;
    let asked = written_marker(&rows);
    let marker = crate::claude_code::journal::marker::text(&asked.id, asked.checkpoint);
    let arced: Vec<crate::runner::store::harness_content::Row> =
        rows.iter().cloned().map(Arc::new).collect();
    assert_eq!(
        super::super::host::Host::written_markers(&*rig.host, &arced),
        std::slice::from_ref(&asked.id),
        "the host recognises the marker it was asked for"
    );
    let compaction = rig.runner.compaction().unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while compaction
        .sessions
        .awaited_marker(&reference)
        .unwrap()
        .is_some()
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the marker was never counted written"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(
        raw_bodies(&rig).len(),
        viewed_from + 2,
        "the marker asked the model nothing"
    );

    // The turn after the marker: Claude Code sends the marker's merged message first, and
    // the gateway sends what it would have sent without the marker.
    turn_started_in_time(
        &rig,
        &binding,
        json!({"prompt": "[[script:cc-turn-5]] after the marker", "send_id": "view-4"}),
    )
    .await;
    let written = as_claude_code_sent(&reference);
    let written: Value = serde_json::from_str(&written).unwrap();
    assert_eq!(
        written["messages"][0]["content"][0]["text"],
        format!("{marker}\n"),
        "Claude Code's request starts from the marker: {written}"
    );
    let after_marker = bodies_from(&rig, viewed_from + 2);
    assert_eq!(after_marker.len(), 1, "{after_marker:?}");
    assert_prefix_holds(&viewed[1], &after_marker[0], "across the marker");
    assert!(
        !after_marker[0].contains("thalamus-marker") && !after_marker[0].contains("Compacted"),
        "the marker reached the model: {}",
        after_marker[0]
    );
    let after_page = full_page(&rig, &provider).await;
    keep_sample("2-after-the-marker", &after_page);
    let now = entries_read(&rig, &provider).await;
    assert_eq!(
        now[..before.len()],
        before[..],
        "the entries kept their numbers"
    );

    // A module restart: the next send resumes Claude Code with `--resume`, from the marker.
    rig.restart().await;
    attach_to_runner(&rig.runner, &rig.store, &mc);
    let resumed_gateway = rig.through_gateway().await;
    turn_started_in_time(
        &rig,
        &binding,
        json!({"prompt": "[[script:cc-turn-6]] after the restart", "send_id": "view-5"}),
    )
    .await;
    let written: Value = serde_json::from_str(&as_claude_code_sent(&reference)).unwrap();
    assert_eq!(
        written["messages"][0]["content"][0]["text"],
        format!("{marker}\n"),
        "the resumed Claude Code starts from the marker: {written}"
    );
    let resumed = bodies_from(&rig, viewed_from + 3);
    assert_eq!(resumed.len(), 1, "{resumed:?}");
    assert_prefix_holds(&after_marker[0], &resumed[0], "across the restart");
    let resumed_entries = entries_read(&rig, &provider).await;
    assert_eq!(
        resumed_entries[..now.len()],
        now[..],
        "the entries kept their numbers"
    );
    let resumed_page = full_page(&rig, &provider).await;
    keep_sample("3-after-a-restart-and-resume", &resumed_page);
    let ordinals: Vec<u64> = resumed_entries.iter().map(|entry| entry.1).collect();
    assert_eq!(
        ordinals,
        (1..=resumed_entries.len() as u64).collect::<Vec<_>>()
    );

    // Hold a live run so the malformed requests reach the compaction checks rather than
    // being rejected for having no admitted run.
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": "[[script:cc-view-refusals]] hold the compaction refusal run", "send_id": "view-refusals"}),
        )
        .await;
    rig.wait_for_request("hold the compaction refusal run")
        .await;
    rig.wait_started(&binding, "view-refusals").await;
    let claude_session = match rig.runner.session(&reference).unwrap().unwrap().content {
        Some(crate::runner::store::harness_content::ContentLocator::ClaudeCode {
            file, ..
        }) => file.file_stem().unwrap().to_string_lossy().into_owned(),
        other => panic!("no session file: {other:?}"),
    };
    let sent = as_claude_code_sent(&reference);
    let received = raw_bodies(&rig).len();
    let refused = |answered: &Answered, why: &str| {
        assert_eq!(answered.status, 400, "{}", answered.body);
        let body: Value = serde_json::from_str(&answered.body).unwrap();
        assert_eq!(body["error"]["type"], "invalid_request_error", "{body}");
        let message = body["error"]["message"].as_str().unwrap_or_default();
        assert!(
            message.contains("the model step was refused (compaction_unavailable)")
                && message.contains(why),
            "{body}"
        );
        assert_eq!(
            answered.headers.get("x-should-retry").map(|v| v.as_bytes()),
            Some(&b"false"[..])
        );
    };
    // A message the session never held, before the newest one.
    let mut unknown: Value = serde_json::from_str(&sent).unwrap();
    let messages = unknown["messages"].as_array_mut().unwrap();
    let newest = messages.len() - 1;
    messages.insert(
        newest,
        json!({"role": "assistant", "content": [{"type": "text", "text": "NEVER_HELD"}]}),
    );
    let answered = send_as_claude_code(
        &rig,
        &resumed_gateway.base_url(),
        &claude_session,
        &unknown.to_string(),
    )
    .await;
    refused(&answered, "isn't in the session file");
    // The marker's output record without the space Claude Code writes after `Compacted`.
    assert!(sent.contains("Compacted </local-command-stdout>"));
    let malformed = sent.replacen(
        "Compacted </local-command-stdout>",
        "Compacted</local-command-stdout>",
        1,
    );
    let answered = send_as_claude_code(
        &rig,
        &resumed_gateway.base_url(),
        &claude_session,
        &malformed,
    )
    .await;
    refused(&answered, "starts with a compaction marker");
    assert_eq!(
        raw_bodies(&rig).len(),
        received,
        "a refused step reached the model"
    );
    rig.release("release-view-refusals");
    let status = settle(&rig.runner, &binding, &run, 120).await;
    assert_eq!(status["state"], "error", "{status}");
    assert_eq!(status["error"]["provider_code"], "compaction_unavailable");
    let received = raw_bodies(&rig).len();
    let idle = send_as_claude_code(
        &rig,
        &resumed_gateway.base_url(),
        &claude_session,
        &malformed,
    )
    .await;
    assert_eq!(idle.status, 403, "{}", idle.body);
    let error: Value = serde_json::from_str(&idle.body).unwrap();
    assert_eq!(error["error"]["type"], "permission_error");
    assert!(error["error"]["message"]
        .as_str()
        .unwrap()
        .contains("no_live_run"));
    assert_eq!(
        raw_bodies(&rig).len(),
        received,
        "the idle replay reached the model"
    );
    drop(gateway);
}

/// What the stand-in received from the gateway for a session of the accepted Claude Code
/// whose plan names no compaction provider, over three turns (a plain one, a tool turn, a
/// plain one): each main request's body, with what differs from one run of the test to the
/// next written as a placeholder: the Claude Code session's id, the device id Claude Code
/// makes up and the test's own folder.
async fn uncompacted_requests(label: &str) -> Vec<String> {
    let rig = Rig::start_with(label, None, &turn_plans()).await;
    let _gateway = rig.through_gateway().await;
    let binding = rig.binding("cc-uncompacted");
    let reference = binding.session_ref().unwrap();
    for (n, prompt) in [
        "[[script:cc-turn-1]] the first turn",
        "[[script:cc-echo]] call echo",
        "[[script:cc-turn-3]] the third turn",
    ]
    .iter()
    .enumerate()
    {
        let mut send = json!({"prompt": prompt, "send_id": format!("plain-{n}")});
        if n == 0 {
            send["model"] = model();
            send["plan"] = plan();
        }
        let status = rig.turn(&binding, send).await;
        assert_eq!(status["state"], "completed", "{prompt}: {status}");
    }
    let session = rig.runner.session(&reference).unwrap().unwrap();
    let claude_session = match &session.content {
        Some(crate::runner::store::harness_content::ContentLocator::ClaudeCode {
            file, ..
        }) => file.file_stem().unwrap().to_string_lossy().into_owned(),
        other => panic!("no session file: {other:?}"),
    };
    let root = rig.root.to_string_lossy().into_owned();
    raw_bodies(&rig)
        .into_iter()
        .map(|body| {
            // The device id Claude Code makes up for each new config folder, in the
            // request's metadata.
            let parsed: Value = serde_json::from_str(&body).unwrap();
            let user: Value =
                serde_json::from_str(parsed["metadata"]["user_id"].as_str().unwrap()).unwrap();
            let device = user["device_id"].as_str().unwrap().to_owned();
            body.replace(&claude_session, "<claude-session>")
                .replace(&root, "<root>")
                .replace(&device, "<device>")
        })
        .collect()
}

/// A Claude Code session whose plan names no compaction provider is forwarded exactly as
/// in the recorded baseline: every request the stand-in model receives equals,
/// byte for byte, the recorded request from the same Claude Code version. With
/// `THALAMUS_CC_CAPTURE_TO` naming a file, the
/// test writes what it received there instead, which is how the capture was taken.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs the pinned Claude Code in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_without_a_compaction_provider_forwards_as_before() {
    let received = uncompacted_requests("real-claude-code-uncompacted").await;
    assert_eq!(received.len(), 4, "a request per step");
    if let Some(file) = std::env::var_os("THALAMUS_CC_CAPTURE_TO") {
        std::fs::write(
            file,
            serde_json::to_string_pretty(&received).unwrap() + "\n",
        )
        .unwrap();
        return;
    }
    let capture: std::borrow::Cow<'_, str> = match real_claude_version() {
        "2.1.330" => include_str!("uncompacted-requests-2.1.330.json").into(),
        "2.1.331" => include_str!("uncompacted-requests-2.1.331.json").into(),
        "2.1.332" => include_str!("uncompacted-requests-2.1.332.json").into(),
        // Up to 2.1.341, only the billing line's cc_version changes between captures.
        "2.1.335" => include_str!("uncompacted-requests-2.1.332.json")
            .replace("cc_version=2.1.332.32e;", "cc_version=2.1.335.5d0;")
            .into(),
        "2.1.336" => include_str!("uncompacted-requests-2.1.332.json")
            .replace("cc_version=2.1.332.32e;", "cc_version=2.1.336.29f;")
            .into(),
        "2.1.337" => include_str!("uncompacted-requests-2.1.332.json")
            .replace("cc_version=2.1.332.32e;", "cc_version=2.1.337.32a;")
            .into(),
        "2.1.341" => include_str!("uncompacted-requests-2.1.332.json")
            .replace("cc_version=2.1.332.32e;", "cc_version=2.1.341.6f5;")
            .into(),
        "2.1.346" => include_str!("uncompacted-requests-2.1.332.json")
            .replace("cc_version=2.1.332.32e;", "cc_version=2.1.346.b50;")
            .replace(
                r#"<claude-session>\\\"}"#,
                r#"<claude-session>\\\",\\\"cc_entrypoint\\\":\\\"sdk-cli\\\"}"#,
            )
            .into(),
        "2.1.347" => include_str!("uncompacted-requests-2.1.332.json")
            .replace("cc_version=2.1.332.32e;", "cc_version=2.1.347.30a;")
            .replace(
                r#"<claude-session>\\\"}"#,
                r#"<claude-session>\\\",\\\"cc_entrypoint\\\":\\\"sdk-cli\\\"}"#,
            )
            .into(),
        "2.1.348" => include_str!("uncompacted-requests-2.1.332.json")
            .replace("cc_version=2.1.332.32e;", "cc_version=2.1.348.ff9;")
            .replace(
                r#"<claude-session>\\\"}"#,
                r#"<claude-session>\\\",\\\"cc_entrypoint\\\":\\\"sdk-cli\\\"}"#,
            )
            .into(),
        "2.1.349" => include_str!("uncompacted-requests-2.1.332.json")
            .replace("cc_version=2.1.332.32e;", "cc_version=2.1.349.801;")
            .replace(
                r#"<claude-session>\\\"}"#,
                r#"<claude-session>\\\",\\\"cc_entrypoint\\\":\\\"sdk-cli\\\"}"#,
            )
            .into(),
        "2.1.350" => include_str!("uncompacted-requests-2.1.332.json")
            .replace("cc_version=2.1.332.32e;", "cc_version=2.1.350.728;")
            .replace(
                r#"<claude-session>\\\"}"#,
                r#"<claude-session>\\\",\\\"cc_entrypoint\\\":\\\"sdk-cli\\\"}"#,
            )
            .into(),
        "2.1.351" => include_str!("uncompacted-requests-2.1.332.json")
            .replace("cc_version=2.1.332.32e;", "cc_version=2.1.351.817;")
            .replace(
                r#"<claude-session>\\\"}"#,
                r#"<claude-session>\\\",\\\"cc_entrypoint\\\":\\\"sdk-cli\\\"}"#,
            )
            .into(),
        "2.1.352" => include_str!("uncompacted-requests-2.1.332.json")
            .replace("cc_version=2.1.332.32e;", "cc_version=2.1.352.fd0;")
            .replace(
                r#"<claude-session>\\\"}"#,
                r#"<claude-session>\\\",\\\"cc_entrypoint\\\":\\\"sdk-cli\\\"}"#,
            )
            .into(),
        "2.1.353" => include_str!("uncompacted-requests-2.1.332.json")
            .replace("cc_version=2.1.332.32e;", "cc_version=2.1.353.e67;")
            .replace(
                r#"<claude-session>\\\"}"#,
                r#"<claude-session>\\\",\\\"cc_entrypoint\\\":\\\"sdk-cli\\\"}"#,
            )
            .into(),
        "2.1.354" => include_str!("uncompacted-requests-2.1.332.json")
            .replace("cc_version=2.1.332.32e;", "cc_version=2.1.354.161;")
            .replace(
                r#"<claude-session>\\\"}"#,
                r#"<claude-session>\\\",\\\"cc_entrypoint\\\":\\\"sdk-cli\\\"}"#,
            )
            .into(),
        "2.1.355" => include_str!("uncompacted-requests-2.1.332.json")
            .replace("cc_version=2.1.332.32e;", "cc_version=2.1.355.41a;")
            .replace(
                r#"<claude-session>\\\"}"#,
                r#"<claude-session>\\\",\\\"cc_entrypoint\\\":\\\"sdk-cli\\\"}"#,
            )
            .into(),
        "2.1.356" => include_str!("uncompacted-requests-2.1.332.json")
            .replace("cc_version=2.1.332.32e;", "cc_version=2.1.356.30b;")
            .replace(
                r#"<claude-session>\\\"}"#,
                r#"<claude-session>\\\",\\\"cc_entrypoint\\\":\\\"sdk-cli\\\"}"#,
            )
            .into(),
        "2.1.357" => include_str!("uncompacted-requests-2.1.332.json")
            .replace("cc_version=2.1.332.32e;", "cc_version=2.1.357.e7f;")
            .replace(
                r#"<claude-session>\\\"}"#,
                r#"<claude-session>\\\",\\\"cc_entrypoint\\\":\\\"sdk-cli\\\"}"#,
            )
            .into(),
        "2.1.358" => include_str!("uncompacted-requests-2.1.332.json")
            .replace("cc_version=2.1.332.32e;", "cc_version=2.1.358.734;")
            .replace(
                r#"<claude-session>\\\"}"#,
                r#"<claude-session>\\\",\\\"cc_entrypoint\\\":\\\"sdk-cli\\\"}"#,
            )
            .into(),
        version => panic!("no request capture for {version}"),
    };
    let captured: Vec<String> = serde_json::from_str(&capture).unwrap();
    assert_eq!(received.len(), captured.len());
    for (at, (now, was)) in received.iter().zip(&captured).enumerate() {
        assert_eq!(now, was, "request {at} differs from the capture");
    }
}

/// The stand-in's plans for [`real_claude_code_reads_its_unchanged_file_again_without_a_rewrite`]:
/// a tool-using turn and a plain one whose replies start with a tag number, as a model that
/// is shown numbered parts echoes one at the start of its reply.
fn tagged_plans() -> Value {
    json!({
        "cc-tagged-echo": [
            {"text": "§7§ Calling echo.", "tools": [{"name": "mcp__thalamus__echo", "input": {"text": "hi"}}]},
            {"text": "§9§ Echo said hi."},
        ],
        "cc-tagged-plain": [{"text": "§11§ Plainly answered."}],
    })
}

/// Wait up to a minute until the runner holds every entry `file`, the session's file,
/// names: a run ends on Claude Code's own report of its turn's end, which can come before
/// the host has taken the newest messages in.
async fn holds_the_file(rig: &Rig, reference: &str, file: &Path) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    loop {
        let mut journal = crate::claude_code::journal::Journal::new(file);
        journal.refresh().unwrap();
        let named: Vec<String> = journal
            .entries(true)
            .unwrap()
            .into_iter()
            .map(|entry| entry.mid)
            .collect();
        let held = rig.runner.stored_mids(reference).unwrap();
        if held == named {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the runner holds {held:?}, the file names {named:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// A session with a compaction provider serves its model replies cleaned of the tag number
/// the model echoed, and stores each under its cleaned form's digest, while Claude Code's
/// file keeps the bytes the model wrote. Reading that file again, unchanged, changes
/// nothing: not at each step of a tool-using turn, not at a module start (which compares
/// the runner's whole index with the file), and not at the resumed turn after it. Nothing
/// is cut or stored again, and the history version stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_reads_its_unchanged_file_again_without_a_rewrite() {
    let mut rig = Rig::start_with("real-claude-code-cleaned-replies", None, &tagged_plans()).await;
    let mc = Arc::new(Mc::default());
    attach_to_runner(&rig.runner, &rig.store, &mc);
    let binding = rig.binding("cc-cleaned-replies");
    let reference = binding.session_ref().unwrap();
    let mut managed = plan();
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let first = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:cc-tagged-echo]] call echo", "send_id": "tagged-0",
                "model": model(), "plan": managed}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");
    let session = rig.runner.session(&reference).unwrap().unwrap();
    assert!(
        session.replies().is_cleaned(),
        "the provider's plan cleans replies"
    );
    let Some(crate::runner::store::harness_content::ContentLocator::ClaudeCode { file, .. }) =
        session.content.clone()
    else {
        panic!("a Claude Code session names its session file");
    };
    holds_the_file(&rig, &reference, &file).await;
    let version = |rig: &Rig| {
        rig.runner
            .session(&reference)
            .unwrap()
            .unwrap()
            .history_version
    };
    let index = |rig: &Rig| rig.runner.stored_entry_index(&reference).unwrap();
    let start = version(&rig);
    let after_tools = index(&rig);
    // The file holds the replies as the model wrote them, and the runner serves them
    // cleaned: the stored digests aren't those of the file's bytes.
    let text = std::fs::read_to_string(&file).unwrap();
    assert!(
        text.contains("§7§ Calling echo.") && text.contains("§9§ Echo said hi."),
        "{text}"
    );
    let read = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 100}),
        )
        .await;
    let replies: Vec<String> = entries(&read)
        .iter()
        .filter(|entry| entry["message"]["role"] == "assistant")
        .flat_map(|entry| texts_of(&entry["message"]))
        .collect();
    assert_eq!(replies, ["Calling echo.", "Echo said hi."], "{read}");

    // A plain turn only extends the file.
    let second = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:cc-tagged-plain]] again", "send_id": "tagged-1"}),
        )
        .await;
    assert_eq!(second["state"], "completed", "{second}");
    holds_the_file(&rig, &reference, &file).await;
    assert_eq!(
        version(&rig),
        start,
        "a turn that only extends rewrote the history"
    );
    let before_restart = index(&rig);
    assert_eq!(
        before_restart[..after_tools.len()],
        after_tools[..],
        "a turn that only extends stored earlier entries again"
    );

    // A module start: the new host walks the runner's stored history back against the
    // file, which nothing has changed since. The newest stretch agrees, so the pass reads
    // one short stretch of index rows, not the whole index.
    rig.restart().await;
    attach_to_runner(&rig.runner, &rig.store, &mc);
    super::follow_again(&rig, &reference).await;
    let session = rig.runner.session(&reference).unwrap().unwrap();
    let handle = session.host.clone().unwrap();
    let before = rig.runner.index_rows_read(&reference);
    super::super::host::Host::catch_up(&*rig.host, &session.key, &handle.id)
        .await
        .unwrap();
    holds_the_file(&rig, &reference, &file).await;
    let walked = rig.runner.index_rows_read(&reference) - before;
    assert!(
        walked <= 16,
        "the module start read {walked} stored index rows, not one short stretch"
    );
    assert_eq!(
        version(&rig),
        start,
        "reading the unchanged file at a module start rewrote the history"
    );
    assert_eq!(
        index(&rig),
        before_restart,
        "reading the unchanged file at a module start stored entries again"
    );

    // The resumed process's turn only extends the file too.
    let third = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:cc-tagged-plain]] after the restart", "send_id": "tagged-2"}),
        )
        .await;
    assert_eq!(third["state"], "completed", "{third}");
    holds_the_file(&rig, &reference, &file).await;
    assert_eq!(version(&rig), start, "the resumed turn rewrote the history");
    let resumed = index(&rig);
    assert_eq!(resumed[..before_restart.len()], before_restart[..]);
    assert!(resumed.len() > before_restart.len(), "{resumed:?}");
}

async fn image_result_view(keep_one: bool) {
    use cortexkit_role_compaction::view::{Edit, EditOp, View};
    let rig = Rig::start_with(
        if keep_one {
            "real-cc-result-both"
        } else {
            "real-cc-result-output"
        },
        None,
        &turn_plans(),
    )
    .await;
    let mc = Arc::new(Mc::default());
    attach_to_runner(&rig.runner, &rig.store, &mc);
    let _gateway = rig.through_gateway().await;
    let binding = rig.binding("cc-result-view");
    let provider = provider(&binding);
    let mut managed = plan();
    managed["compaction_item"] = json!({"provider":"magic-context","preset":"head"});
    const SECOND_PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNkYPhfDwAChwGA60e6kgAAAABJRU5ErkJggg==";
    let mut content = vec![
        json!({"type":"text","text":"SCREENSHOT_ORIGINAL_TEXT"}),
        json!({"type":"image","mimeType":"image/png","data":super::media::PNG}),
    ];
    if keep_one {
        content.push(json!({"type":"image","mimeType":"image/png","data":SECOND_PNG}));
    }
    rig.provider.tool_replies.lock().unwrap().insert(
        ("prefrontal-core".into(), "echo".into()),
        json!({"content":content}),
    );
    turn_started_in_time(&rig, &binding, json!({"prompt":"[[script:cc-echo]] take a screenshot", "send_id":"image-1", "model":model(), "plan":managed})).await;
    let page = full_page(&rig, &provider).await;
    let (entry, part) = page["entries"]
        .as_array()
        .unwrap()
        .iter()
        .find_map(|entry| {
            let part = entry["parts"]
                .as_array()?
                .iter()
                .find(|part| part["output"] == "SCREENSHOT_ORIGINAL_TEXT")?;
            Some((entry, part))
        })
        .unwrap_or_else(|| panic!("no image result tool part: {page}"));
    let attachments = part["attachments"].as_array().unwrap();
    assert_eq!(attachments.len(), if keep_one { 2 } else { 1 }, "{part}");
    let tag = part["tag"].as_u64().unwrap();
    let summary = format!("\u{a7}{tag}\u{a7} SCREENSHOT_SUMMARIZED_TEXT");
    let replace = |field: &str, value: Value| {
        Edit::new(
            1,
            EditOp::Replace {
                mid: entry["mid"].as_str().unwrap().into(),
                part: part["id"].as_str().unwrap().into(),
                field: field.into(),
                value,
                expect: part["digest"].as_str().unwrap().into(),
            },
        )
    };
    let mut edits = vec![replace("output", json!(summary))];
    if keep_one {
        edits.push(replace("attachments", json!([attachments[1]["id"]])));
    }
    let accepted = rig
        .call(
            &provider,
            "session.apply_view",
            json!({"view":View::seal(1, edits)}),
        )
        .await;
    assert_eq!(accepted["answer"], "accepted", "{accepted}");
    let from = raw_bodies(&rig).len();
    turn_started_in_time(&rig, &binding, json!({"prompt":"[[script:cc-turn-3]] describe the edited screenshot", "send_id":"image-2"})).await;
    let requests = bodies_from(&rig, from);
    assert_eq!(requests.len(), 1);
    let request: Value = serde_json::from_str(&requests[0]).unwrap();
    let results: Vec<_> = request["messages"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|message| message["content"].as_array().into_iter().flatten())
        .filter(|block| block["type"] == "tool_result")
        .collect();
    assert_eq!(results.len(), 1, "{request}");
    let image = if keep_one {
        SECOND_PNG
    } else {
        super::media::PNG
    };
    assert_eq!(
        results[0]["content"],
        json!([
            {"type":"text","text":summary},
            {"type":"image","source":{"type":"base64","media_type":"image/png","data":image}}
        ])
    );
}

/// Replacing just the text leaves the stored image inside the real host's tool result.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_tool_result_view_replaces_output_only() {
    image_result_view(false).await;
}

/// Both edits select images from the stored result, not the already replaced text.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_tool_result_view_replaces_output_and_keeps_one_attachment() {
    image_result_view(true).await;
}

/// A run at a new effort on a session rendered from its compaction plan still runs at that
/// effort. The gateway's render drops Claude Code's per-turn control message (no plan item
/// names it), so the effort travels only in the request-level `output_config`, which
/// Claude Code sets for each run. With no control message the gateway doesn't pin that
/// level (`render::pin_effort`), so an effort change here rewrites the cache.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.330 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_compacted_effort_change_runs_at_the_new_effort() {
    let rig = Rig::start_with("real-claude-code-compacted-effort", None, &turn_plans()).await;
    let mc = Arc::new(Mc::default());
    attach_to_runner(&rig.runner, &rig.store, &mc);
    let _gateway = rig.through_gateway().await;
    let binding = rig.binding("cc-compacted-effort");
    let mut managed = plan();
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let at = |variant: &str| json!({"provider": "anthropic", "model": "claude-haiku-5-5", "variant": variant});
    let first_request = raw_bodies(&rig).len();
    for (n, (prompt, variant)) in [
        ("EFFORT_A", "high"),
        ("EFFORT_B", "high"),
        ("EFFORT_C", "low"),
    ]
    .iter()
    .enumerate()
    {
        let mut send = json!({"prompt": format!("[[script:cc-echo]] {prompt}"),
            "send_id": format!("effort-{n}"), "model": at(variant)});
        if n == 0 {
            send["plan"] = managed.clone();
        }
        turn_started_in_time(&rig, &binding, send).await;
    }
    let bodies = bodies_from(&rig, first_request);
    let low: Vec<Value> = bodies
        .iter()
        .map(|body| serde_json::from_str::<Value>(body).unwrap())
        .filter(|body| body["messages"].to_string().contains("EFFORT_C"))
        .collect();
    assert!(!low.is_empty(), "no request carried the third run");
    for body in &low {
        assert_eq!(
            body["output_config"]["effort"], "low",
            "{}",
            body["output_config"]
        );
    }
}
