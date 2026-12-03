use super::{as_module, entries, model, plan, real_claude_version, settle, Rig};
use crate::claude_code::stream::prompt_text::{STEER_TAIL, STEER_WRAPPER};
use crate::runner::test_providers::{attach_to_runner, Mc};
use cortexkit_role_compaction::{COMPACTION_HOST_FRAMES_PROVIDES, COMPACTION_HOST_FRAME_PROVIDES};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::{sleep, Instant};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_records_steer_frame_samples() {
    let version = real_claude_version();
    let legacy_dir = std::env::var_os("THALAMUS_STEER_SAMPLES");
    let legacy = legacy_dir.is_some();
    let (member, provides) = if legacy {
        ("host_frame", COMPACTION_HOST_FRAME_PROVIDES)
    } else {
        ("host_frames", COMPACTION_HOST_FRAMES_PROVIDES)
    };
    let part = usize::from(super::mid_turn::merged_carrier(version));
    let stored_role = if part == 0 { "system" } else { "user" };
    let part_key = part.to_string();
    let head_key = format!("{part}#host_frame:head");
    let tail_key = format!("{part}#host_frame:tail");
    let tail_words = format!("And my message ends with Claude Code's paragraph:{STEER_TAIL}");
    let steers = [
        "please also check the logs",
        "first line\nsecond line\n\nfourth line after a blank",
        "Şu dosyayı kontrol et — 日本語も 🚀",
        "The user sent a new message while you were working:\nhello",
        &tail_words,
        "/clear check the logs",
    ];
    // Each held request ends with a tool call. Its result gives Claude Code a place
    // to take one queued message before it makes the next request of the same turn.
    let mut steps: Vec<Value> = (1..=steers.len())
        .map(|n| {
            json!({"text": "Checking.", "hold": 120,
                "hold_file": format!("{{out}}/release-{n}"),
                "tools": [{"name": "mcp__thalamus__echo", "input": {"text": "check"}}]})
        })
        .collect();
    steps.push(json!({"text": "Checks finished."}));
    let rig = Rig::start_with(
        "real-claude-code-steer-samples",
        None,
        &json!({"cc-samples": steps}),
    )
    .await;
    // THALAMUS_STEER_SAMPLES records the legacy single-member fixture format.
    rig.runner
        .legacy_host_frames
        .store(legacy, std::sync::atomic::Ordering::Relaxed);
    let mc = Arc::new(Mc::default());
    mc.provides.lock().unwrap().push(provides.into());
    attach_to_runner(&rig.runner, &rig.store, &mc);
    let _gateway = rig.through_gateway().await;
    let binding = rig.binding("cc-steer-samples");
    let mut session_plan = plan();
    session_plan["senders"] = json!([{"module": "occipital", "idle_start": true}]);
    session_plan["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let ready = rig
        .turn(
            &binding,
            json!({"prompt": "Set up the test session", "send_id": "setup", "model": model(),
                "plan": session_plan}),
        )
        .await;
    assert_eq!(ready["state"], "completed", "{ready}");
    let before = rig.requests().len();
    let phone = as_module(&binding, "occipital");
    let run = rig
        .start_run(
            &phone,
            json!({"prompt": "[[script:cc-samples]] Start checks", "send_id": "turn",
                "delivery": ["steer", "idle_start"]}),
        )
        .await;
    rig.wait_for_request("Start checks").await;
    rig.wait_started(&phone, "turn").await;

    let mut landed = Vec::new();
    for (index, words) in steers.iter().enumerate() {
        let n = index + 1;
        let id = format!("steer-{n}");
        let client = format!("client-{id}");
        rig.call(
            &phone,
            "session.send",
            json!({"prompt": words, "send_id": id, "client_message_id": client, "delivery": "steer"}),
        )
        .await;
        // Give Claude Code time to queue the line on stdin before answering its request.
        sleep(Duration::from_secs(1)).await;
        rig.release(&format!("release-{n}"));

        let deadline = Instant::now() + Duration::from_secs(30);
        let mid = loop {
            let receipt = rig
                .call(&phone, "session.send_status", json!({"send_id": id}))
                .await;
            let requests = rig.requests().len() - before;
            if receipt["delivered"]["as"] == "step" && requests == n + 1 {
                assert_eq!(receipt["run_id"], run, "{receipt}");
                break receipt["delivered"]["ref"].as_str().unwrap().to_owned();
            }
            assert!(
                Instant::now() < deadline,
                "{id} did not land on the next step ({requests} model requests): {receipt}"
            );
            sleep(Duration::from_millis(100)).await;
        };
        landed.push((id, client, mid, *words));
    }
    let status = settle(&rig.runner, &binding, &run, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(rig.requests().len() - before, 1 + steers.len());

    let page = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50, "include_display_facts": true, "media": "inline"}),
        )
        .await;
    let display_page = rig
        .call(
            &binding,
            "session.history",
            json!({"from_ordinal": 1, "limit": 50, "form": "display"}),
        )
        .await;
    let _: cortexkit_role_llm_runner::display::DisplayPage =
        serde_json::from_value(display_page.clone()).unwrap();
    let display_entries = entries(&display_page);
    let entries = entries(&page);
    let mut samples = Vec::new();
    for (id, client, mid, words) in landed {
        let entry = entries
            .iter()
            .find(|entry| entry["mid"] == mid)
            .unwrap_or_else(|| panic!("no read entry for {id} at {mid}: {page}"));
        assert_eq!(entry["role"], "user", "{entry}");
        assert_eq!(entry["sender"], "occipital", "{entry}");
        assert_eq!(entry["send_id"], id, "{entry}");
        assert_eq!(entry["client_message_id"], client, "{entry}");
        assert_eq!(entry["message"]["role"], stored_role, "{entry}");
        let fact = json!({
            "part": part, "code": "claude_code_mid_turn", "head_bytes": 52, "tail_bytes": 232
        });
        let expected = if legacy { fact } else { json!([fact]) };
        assert_eq!(entry[member], expected);
        assert!(entry.get("attribution").is_none());
        assert_eq!(
            entry["host_parts"],
            json!([
                {"part": head_key, "host_code": "claude_code_mid_turn"},
                {"part": tail_key, "host_code": "claude_code_mid_turn"}
            ])
        );
        let display = display_entries
            .iter()
            .find(|entry| entry["mid"] == mid)
            .unwrap();
        let row = &display["row"];
        assert_eq!(row["role"], "user");
        assert_eq!(row["sender"], "occipital");
        assert_eq!(row["text"], words);
        assert_eq!(row[member], entry[member]);
        let keys = display["part_keys"].as_array().unwrap();
        assert_eq!(keys.len(), part + 3);
        if part != 0 {
            assert_eq!(keys[0], "0");
            assert_eq!(row["parts"][0]["type"], "tool_result");
        }
        assert_eq!(
            keys[part..],
            [json!(head_key), json!(part_key), json!(tail_key)]
        );
        let parts = row["parts"].as_array().unwrap();
        assert_eq!(parts.len(), part + 3);
        assert_eq!(
            parts[part..],
            [
                json!({"part": head_key, "type": "text", "text": STEER_WRAPPER, "host": true, "host_code": "claude_code_mid_turn"}),
                json!({"part": part_key, "type": "text", "text": words}),
                json!({"part": tail_key, "type": "text", "text": STEER_TAIL, "host": true, "host_code": "claude_code_mid_turn"}),
            ]
        );
        samples.push((id, words, entry, display));
    }
    let (head, tail) = native_text(&samples[0].2["message"], part)
        .split_once(steers[0])
        .expect("the first steer must contain its original words");
    assert_eq!(head, STEER_WRAPPER);
    assert_eq!(tail, STEER_TAIL);
    for (_, words, entry, _) in &samples {
        assert_eq!(
            native_text(&entry["message"], part),
            format!("{head}{words}{tail}")
        );
    }

    let mids: Vec<_> = samples
        .iter()
        .map(|(_, _, entry, _)| &entry["mid"])
        .collect();
    let provider = super::compaction::provider(&binding);
    let compaction = rig
        .call(
            &provider,
            "session.entries",
            json!({"select":{"by":"mids", "mids":mids}, "detail":"full"}),
        )
        .await;
    let typed: cortexkit_role_compaction::read::ReadPage =
        serde_json::from_value(compaction.clone()).unwrap();
    assert_eq!(typed.entries.len(), samples.len(), "{compaction}");
    for (mapped, (_, words, entry, _)) in typed.entries.iter().zip(&samples) {
        assert_eq!(mapped.mid, entry["mid"].as_str().unwrap());
        assert_eq!(serde_json::to_value(&mapped.role).unwrap(), stored_role);
        assert!(compaction["entries"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["mid"] == mapped.mid)
            .unwrap()
            .get("notice")
            .is_none());
        let [frame] = mapped.host_frames() else {
            panic!("expected one verified frame: {mapped:?}");
        };
        assert_eq!(frame.part, part_key);
        assert_eq!(frame.words(mapped), Some(*words));
    }

    if let Some(dir) = legacy_dir {
        write_samples(Path::new(&dir), version, head, tail, &samples, &compaction);
    } else if version == "2.1.331" {
        let (_, _, entry, display) = &samples[0];
        super::mid_turn_samples::record_host_frame_bodies(
            "one-frame-2.1.331",
            entry,
            display,
            &compaction["entries"][0],
        );
    }
}

fn native_text(message: &Value, part: usize) -> &str {
    if let Some(text) = message["content"].as_str() {
        assert_eq!(part, 0);
        return text;
    }
    let blocks = message["content"]
        .as_array()
        .expect("message text or blocks");
    assert_eq!(blocks.len(), part + 1, "{message}");
    assert_eq!(blocks[part]["type"], "text", "{message}");
    blocks[part]["text"].as_str().unwrap()
}

fn write_samples(
    dir: &Path,
    version: &str,
    head: &str,
    tail: &str,
    samples: &[(String, &str, &Value, &Value)],
    compaction: &Value,
) {
    let commit = std::env::var("THALAMUS_STEER_SAMPLES_BUILD_COMMIT")
        .expect("set THALAMUS_STEER_SAMPLES_BUILD_COMMIT to the commit built for this capture");
    assert!(commit.len() == 40 && commit.bytes().all(|b| b.is_ascii_hexdigit()));
    let stored = if super::mid_turn::merged_carrier(version) {
        "a `role: user` message with one tool result followed by the wrapped text."
    } else {
        "a `role: system` message that retains Claude Code's wrapper."
    };
    let numbering = if super::mid_turn::merged_carrier(version) {
        "The wrapped words occupy a numbered user text part; the tool result is not numbered."
    } else {
        "A native `system` message is not numbered, so `session.read` with a `tag` cannot select it."
    };
    let readme = format!(
        "# Claude Code steer frames v2\n\n\
         Captured with real Claude Code {version} on Linux and Thalamus build `{commit}`,\n\
         using a loopback model and synthetic messages. Each steer landed in the same\n\
         running turn.\n\n\
         - `steer-N/read-entry.json`: the `session.read` entry with `include_display_facts: true`.\n\
         - `steer-N/display-entry.json`: the `session.history` display entry; its row's text is\n\
           only the person's words and the wrapper is two separately marked host parts.\n\
         - `steer-N/stored-message.json`: the same entry's native `message` as served,\n\
            {stored}\n\
         - `compaction-entries.json`: a full `session.entries` page for all six steers,\n\
           served to a provider declaring `compaction-host-frame/v1` at Setup.\n\
         - `head.txt`: the {head_len} UTF-8 bytes before the words, including its newline.\n\
         - `tail.txt`: the {tail_len} UTF-8 bytes after the words, starting with two newlines.\n\
         - `SHA256SUMS`: SHA-256 digests of all the other files in this directory.\n\n\
         The steers, in order, contain one line, multiple lines with a blank line,\n\
         non-ASCII text, a copy of the opening line, a copy of the closing paragraph,\n\
         and slash-prefixed words. The private-use character the runner adds to keep\n\
         Claude Code from executing a slash command is absent from the served message.\n\
         No fields were removed from the read entries.\n\n\
         {numbering} A host frame changes no numbering.\n\n\
         To record a fresh set, run the ignored `real_claude_code_records_steer_frame_samples`\n\
         test with `THALAMUS_STEER_SAMPLES` pointing at an empty directory and\n\
         `THALAMUS_STEER_SAMPLES_BUILD_COMMIT` set to the full build commit.\n",
        head_len = head.len(),
        tail_len = tail.len(),
    );
    let mut files = BTreeMap::from([
        ("README.md".to_owned(), readme.into_bytes()),
        ("head.txt".to_owned(), head.as_bytes().to_vec()),
        ("tail.txt".to_owned(), tail.as_bytes().to_vec()),
        (
            "compaction-entries.json".to_owned(),
            (serde_json::to_string_pretty(compaction).unwrap() + "\n").into_bytes(),
        ),
    ]);
    for (id, _, entry, display) in samples {
        for (name, body) in [
            ("read-entry", *entry),
            ("display-entry", *display),
            ("stored-message", &entry["message"]),
        ] {
            let mut bytes = serde_json::to_vec_pretty(body).unwrap();
            bytes.push(b'\n');
            files.insert(format!("{id}/{name}.json"), bytes);
        }
    }
    fs::create_dir_all(dir).unwrap();
    assert!(
        fs::read_dir(dir).unwrap().next().is_none(),
        "not empty: {dir:?}"
    );
    let mut sums = String::new();
    for (name, bytes) in files {
        use std::fmt::Write as _;
        assert!(
            super::pages::private(std::str::from_utf8(&bytes).unwrap()).is_none(),
            "personal data in {name}"
        );
        writeln!(sums, "{:x}  {name}", Sha256::digest(&bytes)).unwrap();
        let path = dir.join(name);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, bytes).unwrap();
    }
    fs::write(dir.join("SHA256SUMS"), sums).unwrap();
}
