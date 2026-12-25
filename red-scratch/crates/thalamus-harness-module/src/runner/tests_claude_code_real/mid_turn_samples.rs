use super::*;
use crate::claude_code::stream::prompt_text::{MARK, STEER_TAIL, STEER_WRAPPER};
use crate::runner::test_providers::{attach_to_runner, Mc};
use cortexkit_role_compaction::read::{ReadPage, Role};
use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
use cortexkit_role_compaction::COMPACTION_HOST_FRAMES_PROVIDES;
use cortexkit_role_llm_runner::display::DisplayRow;
use cortexkit_role_llm_runner::read::{ReadPage as RunnerReadPage, TagReadAnswer};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_records_merged_mid_turn_reader_bodies() {
    if !mid_turn::merged_carrier(real_claude_version()) {
        // The steer-frame recorder checks the standalone system message on older releases.
        return;
    }
    for (label, tool_count, words) in [
        ("single", 1, &["/clear MID_TURN_SINGLE"][..]),
        ("parallel", 2, &["MID_TURN_PARALLEL"][..]),
        ("two-sends", 1, &["MID_TURN_FIRST", "MID_TURN_SECOND"][..]),
    ] {
        record_case(label, tool_count, words).await;
    }
}

async fn record_case(label: &str, tool_count: usize, words: &[&str]) {
    let tool = |input: &str| json!({"name":"mcp__thalamus__echo", "input":{"text":input}});
    let calls: Vec<Value> = (0..tool_count)
        .map(|n| tool(&format!("work {n}")))
        .collect();
    let plans = json!({"mid-turn-sample":[
        {"text":"Work started.", "tools":calls},
        {"text":"Citing the words.", "tools":[tool("citation")]},
        {"text":"Work finished."}
    ]});
    let rig = Rig::start_with(&format!("cc-mid-turn-sample-{label}"), None, &plans).await;
    let mc = Arc::new(Mc::default());
    mc.provides
        .lock()
        .unwrap()
        .push(COMPACTION_HOST_FRAMES_PROVIDES.into());
    attach_to_runner(&rig.runner, &rig.store, &mc);
    let _gateway = rig.through_gateway().await;
    let binding = rig.binding(&format!("cc-mid-turn-{label}"));
    let reference = binding.session_ref().unwrap();
    if tool_count > 1 {
        // Claude Code only runs MCP calls concurrently if their listing says they are read-only.
        mcp::READ_ONLY_LISTINGS
            .lock()
            .unwrap()
            .insert(reference.clone());
    }
    let mut managed = plan();
    managed["compaction_item"] = json!({"provider":"magic-context", "preset":"head"});
    managed["senders"] = json!([{"module":"occipital", "idle_start":true}]);
    let setup = rig.turn(&binding, json!({
        "prompt":"[[script:plain]] Set up the citation test.", "send_id":"setup", "plan":managed, "model":model(),
    })).await;
    assert_eq!(setup["state"], "completed", "{setup}");
    let provider = super::compaction::provider(&binding);
    let view = View::seal(
        1,
        vec![Edit::new(
            1,
            EditOp::Insert {
                at: InsertAt::Start,
                message: InsertedMessage::new(
                    "sample-summary",
                    Role::User,
                    vec!["A summary before the original messages.".into()],
                ),
            },
        )],
    );
    let applied = rig
        .call(&provider, "session.apply_view", json!({"view":view}))
        .await;
    assert_eq!(applied["answer"], "accepted", "{applied}");

    let phone = as_module(&binding, "occipital");
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let run = rig
        .start_run(
            &binding,
            json!({"prompt":"[[script:mid-turn-sample]] Start work.", "send_id":"start"}),
        )
        .await;
    rig.wait_for_echoes(tool_count).await;
    let journal = super::media::session_file(&rig, &reference);
    for (n, word) in words.iter().enumerate() {
        let result = rig
            .call(
                &phone,
                "session.send",
                json!({
                    "prompt":word, "send_id":format!("steer-{n}"), "delivery":"steer",
                }),
            )
            .await;
        assert_eq!(result["run_id"], run, "{result}");
        wait_for_enqueue(&journal, word).await;
    }
    gate.add_permits(tool_count + 1);
    let status = settle(&rig.runner, &binding, &run, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(status["usage"]["steps"], 3, "{status}");
    let call_key = rig.echo_keys().last().unwrap().clone();
    let requests = rig.requests();
    assert_eq!(requests.len(), 4, "{requests:?}");
    let citing_request = &requests[2];
    assert!(
        !citing_request.to_string().contains(MARK),
        "the gateway must remove the slash mark"
    );

    let page = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal":1, "limit":50, "include_display_facts":true}),
        )
        .await;
    let _: RunnerReadPage = serde_json::from_value(page.clone()).unwrap();
    let found = entries(&page);
    let carrier = found
        .iter()
        .find(|entry| {
            entry["message"]["role"] == "user"
                && entry["message"]["content"][0]["type"] == "tool_result"
                && words
                    .iter()
                    .all(|word| entry["message"].to_string().contains(word))
        })
        .unwrap_or_else(|| panic!("missing merged message: {page}"));
    let mid = carrier["mid"].as_str().unwrap();
    let blocks = carrier["message"]["content"].as_array().unwrap();
    assert_eq!(blocks.len(), tool_count + words.len(), "{carrier}");
    assert!(blocks[..tool_count]
        .iter()
        .all(|block| block["type"] == "tool_result"));
    let display = rig
        .call(
            &binding,
            "session.history",
            json!({"from_mid":mid, "limit":1, "form":"display"}),
        )
        .await;
    let displayed = entries(&display);
    let row = &displayed[0]["row"];
    let compaction = rig
        .call(
            &provider,
            "session.entries",
            json!({"select":{"by":"mids", "mids":[mid]}, "detail":"full"}),
        )
        .await;
    let compaction_page: ReadPage = serde_json::from_value(compaction.clone()).unwrap();
    let mapped = &compaction_page.entries[0];
    assert_eq!(mapped.mid, mid);
    let frames = carrier["host_frames"].as_array().expect("read frames");
    assert_eq!(frames.len(), words.len(), "{carrier}");
    assert!(carrier.get("host_frame").is_none(), "{carrier}");
    assert!(row.get("host_frame").is_none(), "{row}");
    assert!(mapped.host_frame.is_none(), "{compaction}");
    assert!(
        compaction["entries"][0].get("notice").is_none(),
        "{compaction}"
    );
    assert_eq!(row["host_frames"], carrier["host_frames"], "{row}");
    assert_eq!(
        row["text"],
        cortexkit_role_llm_runner::run::join_text_parts(words.iter().copied()),
        "{row}"
    );
    assert_eq!(row["sender"], "occipital", "{row}");
    assert_eq!(mapped.host_frames().len(), words.len(), "{compaction}");
    // With several sends in the message, each is named with exactly its own words.
    let joined = carrier["joined_sends"]
        .as_array()
        .map_or(&[][..], |sends| sends);
    assert_eq!(row["joined_sends"], carrier["joined_sends"], "{row}");
    let shown: DisplayRow = serde_json::from_value(row.clone()).unwrap();
    let keys: Option<Vec<String>> =
        serde_json::from_value(displayed[0]["part_keys"].clone()).unwrap();
    let shown = shown.joined_send_words(keys.as_deref());
    let sent = (words.len() > 1).then(|| words.to_vec());
    assert_eq!(shown, sent, "{row}");
    let sends = if words.len() > 1 { words.len() } else { 0 };
    assert_eq!(joined.len(), sends, "{carrier}");
    for (sent, word) in joined.iter().zip(words) {
        let text = blocks[sent["part"].as_u64().unwrap() as usize]["text"].as_str();
        let range = |edge: &str| sent[edge].as_u64().unwrap() as usize;
        assert_eq!(
            &text.unwrap()[range("start")..range("end")],
            *word,
            "{sent}"
        );
        assert_eq!(sent["sender"], "occipital", "{sent}");
    }
    for (n, word) in words.iter().enumerate() {
        let suffix = if n + 1 < words.len() { "\n" } else { "" };
        let part = tool_count + n;
        assert_eq!(
            frames[n],
            json!({
                "part":part, "code":"claude_code_mid_turn", "head_bytes":52,
                "tail_bytes":232 + suffix.len()
            })
        );
        let frame = &mapped.host_frames()[n];
        assert_eq!(frame.part, part.to_string());
        assert_eq!(frame.words(mapped), Some(*word));
        assert_eq!(
            blocks[part]["text"],
            format!("{STEER_WRAPPER}{word}{STEER_TAIL}{suffix}")
        );
        let tag = super::attest::tag_in(citing_request, word);
        let tagged = rig
            .call(
                &binding,
                "session.read",
                json!({"tag":tag, "call_key":call_key}),
            )
            .await;
        let _: TagReadAnswer = serde_json::from_value(tagged.clone()).unwrap();
        assert_eq!(tagged["entry"]["mid"], mid, "{tagged}");
        assert_eq!(tagged["part"], part, "{tagged}");
        assert_eq!(
            tagged["entry"]["host_frames"], carrier["host_frames"],
            "{tagged}"
        );
        assert!(tagged.get("host").is_none(), "{tagged}");
        record(label, &format!("tag-read-{n}.json"), &tagged);
    }
    let read = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal":carrier["ordinal"], "limit":1, "include_display_facts":true}),
        )
        .await;
    assert_eq!(entries(&read)[0]["mid"], mid, "{read}");
    record(label, "session-read.json", &read);
    record(label, "display.json", &display);
    record(label, "compaction-entries.json", &compaction);
    if label == "two-sends" {
        record_host_frame_bodies(
            "two-frames-2.1.332",
            &entries(&read)[0],
            &displayed[0],
            &compaction["entries"][0],
        );
    }
    rig.host.shutdown().await;
    if tool_count > 1 {
        mcp::READ_ONLY_LISTINGS.lock().unwrap().remove(&reference);
    }
}

async fn wait_for_enqueue(journal: &Path, word: &str) {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            if std::fs::read_to_string(journal)
                .unwrap()
                .lines()
                .filter_map(|line| serde_json::from_str::<Value>(line).ok())
                .any(|row| {
                    row["type"] == "queue-operation"
                        && row["operation"] == "enqueue"
                        && row["content"].as_str().is_some_and(|content| {
                            content.strip_prefix(MARK).unwrap_or(content) == word
                        })
                })
            {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("the native host never queued {word}"));
}

fn record(case: &str, name: &str, value: &Value) {
    let Some(folder) = std::env::var_os("THALAMUS_CC_MID_TURN_READER_SAMPLES") else {
        return;
    };
    write(&PathBuf::from(folder).join(case), name, value);
}

pub(super) fn record_host_frame_bodies(
    case: &str,
    read: &Value,
    display: &Value,
    compaction: &Value,
) {
    let Some(folder) = std::env::var_os("THALAMUS_CC_HOST_FRAMES_SAMPLES") else {
        return;
    };
    let folder = PathBuf::from(folder).join(case);
    write(&folder, "session-read-message.json", read);
    write(&folder, "display-entry.json", display);
    write(&folder, "compaction-entry.json", compaction);
}

fn write(folder: &Path, name: &str, value: &Value) {
    let text = serde_json::to_string_pretty(value).unwrap() + "\n";
    assert!(
        pages::private(&text).is_none(),
        "personal data in {folder:?}/{name}"
    );
    std::fs::create_dir_all(folder).unwrap();
    use std::io::Write as _;
    std::fs::File::create_new(folder.join(name))
        .unwrap()
        .write_all(text.as_bytes())
        .unwrap();
}
