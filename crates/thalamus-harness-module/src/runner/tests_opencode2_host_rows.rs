use super::*;
use crate::runner::store::entry_codec::opencode2::CONTINUED_AFTER_INTERRUPTION;
use crate::runner::store::entry_codec::opencode2::CONTINUED_AFTER_OUTPUT_LIMIT;
use crate::runner::store::entry_codec::opencode2::CONTINUED_AFTER_RESTART;
use crate::runner::store::entry_codec::opencode2::CONTINUED_AFTER_RESTART_TEXT;
use crate::runner::store::entry_codec::opencode2::*;

fn managed() -> Value {
    let mut plan = plan(&["aft", "prefrontal-core"]);
    plan["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    plan
}

fn provider(binding: &super::super::Binding) -> super::super::Binding {
    let mut provider = binding.clone();
    provider.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".into(),
        "v1".into(),
    )]));
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    provider
}

/// The fact a compaction entry or notice carries for a coded continuation row: the
/// compaction contract names the row's one text by its stored key.
fn compaction_fact(code: &str) -> Value {
    json!([{"part": "text", "host_code": code}])
}

/// Check a read entry's host fact the way a reader of the llm-runner contract applies it:
/// project the entry's stored body with the contract's own projection, and require the
/// fact to name one of the projected parts by its key (`ReadMessage::check_host_parts`).
/// For a native `synthetic` row that key is `0`.
fn assert_read_fact(entry: &Value, code: &str) {
    assert_eq!(
        entry["host_parts"],
        json!([{"part": "0", "host_code": code}])
    );
    let typed: cortexkit_role_llm_runner::read::ReadMessage =
        serde_json::from_value(entry.clone()).unwrap();
    let shown = cortexkit_role_llm_runner::display::project(
        crate::compaction::OPENCODE2_SERIALIZER_PROFILE,
        &entry["message"],
        None,
    )
    .unwrap();
    let keys: Vec<&str> = shown.parts.iter().map(|part| part.part()).collect();
    typed
        .check_host_parts(&shown.role, &keys)
        .unwrap_or_else(|error| panic!("{error}: {entry}"));
}

async fn assert_row(rig: &Rig, binding: &super::super::Binding, code: &str) -> Value {
    let read = rig
        .call(
            binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 100, "include_display_facts": true}),
        )
        .await;
    let entry = read["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| host_code(&entry["message"]) == Some(code))
        .unwrap_or_else(|| panic!("no {code} row: {read}"))
        .clone();
    assert_read_fact(&entry, code);
    let page = rig
        .call(
            &provider(binding),
            "session.entries",
            json!({"select": {"by": "mids", "mids": [entry["mid"]]}, "detail": "full"}),
        )
        .await;
    assert_eq!(page["entries"][0]["mid"], entry["mid"]);
    assert_eq!(page["entries"][0]["host_parts"], compaction_fact(code));
    let display = rig
        .call(
            binding,
            "session.history",
            json!({"limit": 100, "form": "display"}),
        )
        .await;
    let shown = display["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|shown| shown["mid"] == entry["mid"])
        .unwrap_or_else(|| panic!("no display row: {display}"));
    assert_eq!(shown["row"]["parts"][0]["host_code"], code, "{shown}");
    assert_eq!(shown["row"]["parts"][0]["host"], true, "{shown}");
    // The row's part and the read's fact carry the same key.
    assert_eq!(
        shown["row"]["parts"][0]["part"],
        entry["host_parts"][0]["part"]
    );
    entry
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_continuation_host_rows_and_model_request_bytes() {
    let mut requests = Vec::new();
    for declares in [false, true] {
        let mc = Arc::new(super::super::test_providers::Mc::default());
        if declares {
            mc.provides
                .lock()
                .unwrap()
                .push(cortexkit_role_compaction::COMPACTION_HOST_PARTS_PROVIDES.into());
        }
        let rig = Rig::start_with("real-opencode2-host-rows", Some(mc.clone())).await;
        let binding = rig.binding("ses_hostrows");
        let status = rig
            .turn(
                &binding,
                json!({"prompt": "INCOMPLETE_STREAM then finish.",
            "send_id": "first", "model": model(), "plan": managed()}),
            )
            .await;
        assert_eq!(status["state"], "completed", "{status}");
        let native = native_of(&rig, &binding);
        let rows = settled_rows(&rig, &native).await;
        // OpenCode 2.3.0 retries the same request instead of writing a continuation
        // row. The failed reply remains a numbered assistant, not a host note.
        let replies: Vec<_> = rows
            .iter()
            .filter(|row| row["type"] == "assistant")
            .collect();
        assert_eq!(replies.len(), 2, "{rows:?}");
        let failed = replies[0];
        assert_eq!(failed["finish"], "error");
        assert_eq!(failed["error"]["type"], "provider.invalid-output");
        assert_eq!(failed["content"][0]["text"], "A partial answer.");
        assert_eq!(replies[1]["content"][0]["text"], "PROBE_DONE");
        assert!(replies[1].get("error").is_none(), "{rows:?}");
        assert!(!rows
            .iter()
            .any(|row| host_code(row) == Some(CONTINUED_AFTER_INTERRUPTION)));
        assert_eq!(rig.captures().len(), 2);
        let written = server_api(
            &rig,
            "POST",
            &format!("/api/session/{native}/synthetic"),
            Some(&json!({"text": CONTINUED_AFTER_RESTART_TEXT, "resume": false})),
        );
        assert!(written.get("error").is_none(), "{written}");
        let status = rig
            .turn(
                &binding,
                json!({"prompt": "CUT_ONCE_TURN at the cap.", "send_id": "limit"}),
            )
            .await;
        assert_eq!(status["state"], "completed", "{status}");
        let status = rig
            .turn(
                &binding,
                json!({"prompt": "EACH_TOOL cite the host notes.", "send_id": "cite"}),
            )
            .await;
        assert_eq!(status["state"], "completed", "{status}");
        let read = rig
            .call(
                &binding,
                "session.read",
                json!({"from_ordinal": 1, "limit": 100, "include_display_facts": true}),
            )
            .await;
        let entry = read["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["mid"] == failed["id"])
            .unwrap_or_else(|| panic!("no failed reply: {read}"));
        assert_eq!(entry["role"], "assistant");
        assert_eq!(entry["message"]["error"], failed["error"]);
        assert_eq!(entry["message"]["finish"], "error");
        assert_eq!(entry["run"]["final"], false);
        assert!(entry.get("host_parts").is_none(), "{entry}");
        let page = rig
            .call(
                &provider(&binding),
                "session.entries",
                json!({"select": {"by": "after"}, "detail": "full"}),
            )
            .await;
        let compact = page["entries"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["mid"] == entry["mid"])
            .unwrap();
        assert_eq!(highest_tag(compact), 2, "{compact}");
        let answer = page["entries"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["mid"] == replies[1]["id"])
            .unwrap();
        assert_eq!(highest_tag(answer), 3, "{answer}");
        assert!(compact.get("host_parts").is_none(), "{compact}");
        if declares {
            assert_row(&rig, &binding, CONTINUED_AFTER_RESTART).await;
            assert_row(&rig, &binding, CONTINUED_AFTER_OUTPUT_LIMIT).await;
            record_samples(&rig, &binding, &mc).await;
        } else {
            assert!(compact.get("host_parts").is_none(), "{compact}");
        }
        requests.push(
            rig.raw_captures()
                .into_iter()
                .map(|(path, _, body)| (path, body))
                .collect::<Vec<_>>(),
        );
        rig.running.shutdown().await;
    }
    assert!(
        requests[0].len() >= 4,
        "the turns did not make their model requests"
    );
    assert_eq!(
        requests[0], requests[1],
        "the capability changed model request bytes"
    );
}

pub(super) async fn settled_rows(rig: &Rig, native: &str) -> Vec<Value> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        let rows = server_api(
            rig,
            "GET",
            &format!("/api/session/{native}/message?order=asc&limit=100"),
            None,
        );
        let rows = rows["data"].as_array().unwrap().clone();
        if rows.last().is_some_and(|row| row["type"] == "idle") {
            return rows;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the host did not reach idle: {rows:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_output_limit_stores_a_coded_host_row_before_the_guard() {
    let mc = Arc::new(super::super::test_providers::Mc::default());
    mc.provides
        .lock()
        .unwrap()
        .push(cortexkit_role_compaction::COMPACTION_HOST_PARTS_PROVIDES.into());
    let rig = Rig::start_with("real-opencode2-host-limit", Some(mc)).await;
    let binding = rig.binding("ses_hostlimit");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "CUT_TURN at the cap.", "send_id": "limit",
        "model": model(), "plan": managed(), "generation": {"max_output_tokens": 3}}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(
        rig.captures().len(),
        1,
        "the guard must refuse the continuation before the model"
    );
    // The host writes the row before making the continuation's refused request.
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    assert_row(&rig, &binding, CONTINUED_AFTER_OUTPUT_LIMIT).await;
    rig.running.shutdown().await;
}

/// Record only serializer output, scrubbed using the fixture's roots and environment,
/// before publishing it as a versioned wire sample.
fn record(rig: &Rig, name: &str, value: &Value) {
    let Some(dir) = std::env::var_os("THALAMUS_HOST_ROWS_RECORD_DIR") else {
        return;
    };
    let mut text = serde_json::to_string_pretty(value).unwrap() + "\n";
    text = text.replace(rig.root.to_str().unwrap(), "/scratch");
    let repo = std::path::Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../thalamus-harness-module"
    ))
    .parent()
    .unwrap()
    .parent()
    .unwrap();
    text = text.replace(repo.to_str().unwrap(), "/repo");
    for key in ["USER", "LOGNAME", "USERNAME", "HOSTNAME"] {
        if let Ok(value) = std::env::var(key) {
            if !value.is_empty() {
                text = text
                    .replace(&format!("/{value}/"), "/sample/")
                    .replace(&format!("{value}@"), "sample@");
                if key == "HOSTNAME" {
                    text = text.replace(&value, "sample-host");
                }
            }
        }
    }
    assert!(
        !text.contains("/Users/") && !text.contains("/var/folders") && !text.contains('@'),
        "private data in sample {name}"
    );
    let dir = repo.join(dir);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join(name), text).unwrap();
}

async fn record_samples(
    rig: &Rig,
    binding: &super::super::Binding,
    mc: &super::super::test_providers::Mc,
) {
    let read = rig
        .call(
            binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 100, "include_display_facts": true}),
        )
        .await;
    let entries: Vec<Value> = read["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|entry| host_code(&entry["message"]).is_some())
        .cloned()
        .collect();
    // 2.3.0 retries the failed reply without an interruption-continuation row.
    assert_eq!(entries.len(), 2);
    let mids: Vec<Value> = entries.iter().map(|entry| entry["mid"].clone()).collect();
    let page = rig
        .call(
            &provider(binding),
            "session.entries",
            json!({"select": {"by": "mids", "mids": mids}, "detail": "full"}),
        )
        .await;
    record(rig, "opencode2-entries.json", &page);
    let mut legacy: cortexkit_role_compaction::read::ReadPage =
        serde_json::from_value(page).unwrap();
    legacy.entries = crate::neutral::host_parts_as_declared(&legacy.entries, false).into_owned();
    record(
        rig,
        "opencode2-entries-legacy.json",
        &serde_json::to_value(legacy).unwrap(),
    );
    let display = rig
        .call(
            binding,
            "session.history",
            json!({"limit": 100, "form": "display"}),
        )
        .await;
    let reference = binding.session_ref().unwrap();
    let key: String = rig.store.with_read(|conn| conn.query_row(
        "SELECT call_key FROM harness_runner_tool_call WHERE session_ref=?1 ORDER BY changed_at DESC LIMIT 1",
        [&reference], |row| row.get(0))).unwrap_or_else(|error| panic!("no citing call: {error}; requests: {:?}", rig.captures()));
    rig.runner.compaction_notify(&reference).await.unwrap();
    for entry in entries {
        let code = host_code(&entry["message"]).unwrap();
        record(rig, &format!("{code}-read.json"), &entry);
        let shown = display["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["mid"] == entry["mid"])
            .unwrap();
        let _: cortexkit_role_llm_runner::display::DisplayRow =
            serde_json::from_value(shown["row"].clone()).unwrap();
        record(rig, &format!("{code}-display.json"), &shown["row"]);
        let tag: i64 = rig
            .store
            .with_read(|conn| {
                conn.query_row(
            "SELECT number FROM runner_part_number WHERE session_ref=?1 AND mid=?2 AND part='text'",
            rusqlite::params![reference, entry["mid"].as_str().unwrap()], |row| row.get(0))
            })
            .unwrap();
        let tagged = rig
            .call(
                binding,
                "session.read",
                json!({"tag": tag, "call_key": key}),
            )
            .await;
        let _: cortexkit_role_llm_runner::read::TagReadAnswer =
            serde_json::from_value(tagged.clone()).unwrap();
        assert_eq!(tagged["host_code"], code);
        // The answer's entry is the read entry: its fact names the projected part.
        assert_read_fact(&tagged["entry"], code);
        record(rig, &format!("{code}-tag-read.json"), &tagged);
        let calls = mc.calls_to("compaction.notice");
        let notice = calls
            .iter()
            .find(|notice| {
                notice["params"]["entries"]
                    .as_array()
                    .is_some_and(|entries| {
                        entries.iter().any(|row| {
                            row["mid"] == entry["mid"] && row["host_parts"] == compaction_fact(code)
                        })
                    })
            })
            .unwrap_or_else(|| panic!("no notice carried {code}: {calls:?}"));
        let _: cortexkit_role_compaction::notice::NoticeRequest =
            serde_json::from_value(notice["params"].clone()).unwrap();
        record(rig, &format!("{code}-notice.json"), &notice["params"]);
    }
}
