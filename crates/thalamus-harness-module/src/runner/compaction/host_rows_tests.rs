use std::sync::atomic::Ordering;

use cortexkit_role_compaction::COMPACTION_HOST_PARTS_PROVIDES;
use serde_json::{json, Value};

use crate::runner::compaction::rig::{mid, surface, Rig, Shape};
use crate::runner::store::entry_codec::opencode2::CONTINUED_AFTER_INTERRUPTION;
use crate::runner::store::entry_codec::opencode2::CONTINUED_AFTER_INTERRUPTION_TEXT;
use crate::runner::store::entry_codec::opencode2::CONTINUED_AFTER_OUTPUT_LIMIT_TEXT;
use crate::runner::store::entry_codec::opencode2::CONTINUED_AFTER_RESTART_TEXT;
use crate::runner::store::entry_codec::opencode2::*;

#[tokio::test]
async fn pi_user_host_parts_cost_no_reader_lookup_on_reads_or_mapping() {
    use crate::runner::store::harness_content::HarnessContent;
    use std::sync::{atomic::AtomicUsize, Arc};

    #[derive(Default)]
    struct FactsReader(AtomicUsize);
    impl HarnessContent for FactsReader {
        fn profile(&self) -> &'static str {
            crate::compaction::PI_SERIALIZER_PROFILE
        }
        fn messages(&self, _: &[&str]) -> Result<std::collections::HashMap<String, Value>, String> {
            panic!("host-part facts must not read Pi bodies")
        }
        fn host_parts(
            &self,
            _: &[&str],
        ) -> Result<
            std::collections::HashMap<String, Vec<cortexkit_role_llm_runner::read::HostPart>>,
            String,
        > {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(Default::default())
        }
    }
    let rows = Shape::Pi.prompt(0, 1_000);
    let rig = Rig::new(Shape::Pi, rows.clone()).await;
    let reader = Arc::new(FactsReader::default());
    rig.runner
        .store
        .install_test_reader(&rig.key, reader.clone());
    rig.runner.set_host_parts(true);
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    let row = &rows[0];
    assert!(rig
        .runner
        .host_parts_of(
            &rig.key,
            &session,
            row["id"].as_str().unwrap(),
            "user",
            row,
            false
        )
        .unwrap()
        .is_empty());
    let known = rig
        .runner
        .compaction_known(&rig.key, &session, &rows)
        .await
        .unwrap();
    assert!(known.host_parts.is_empty());
    assert_eq!(
        reader.0.load(Ordering::Relaxed),
        0,
        "Pi asked its journal for host facts"
    );
    assert_eq!(
        crate::runner::store::entry_codec::for_session(&session)
            .unwrap()
            .host_parts(row),
        Some(Vec::new())
    );
}

#[test]
fn claude_host_rows_map_raw_journal_facts_to_identical_frozen_page_and_notice_bytes() {
    let dir = std::path::Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../thalamus-harness-module"
    ))
    .join("test-vectors/host-rows-v1");
    let page_bytes = std::fs::read(dir.join("claude-code-entries.json")).unwrap();
    let mut page: Value = serde_json::from_slice(&page_bytes).unwrap();
    let original = page["entries"][0].clone();
    let content: Vec<Value> = original["parts"]
        .as_array()
        .unwrap()
        .iter()
        .map(|part| {
            assert_eq!(part["kind"], "text");
            json!({"type": "text", "text": part["text"]})
        })
        .collect();
    let row = json!({"id": original["mid"], "type": "message", "role": "user",
        "time": {"created": original["written_at"]}, "message": {"role": "user", "content": content}});
    let mut known = crate::neutral::Known::default();
    known.host_parts.insert(
        original["mid"].as_str().unwrap().into(),
        serde_json::from_value(json!([{"part": "1", "host_code": "interrupted"}])).unwrap(),
    );
    let mut entry = crate::neutral::claude_code::entry(
        0,
        &row,
        original["ordinal"].as_u64().unwrap(),
        &known,
        &Default::default(),
    )
    .unwrap()
    .unwrap();
    crate::neutral::number(2, std::slice::from_mut(&mut entry));
    // Numbering above also seals the checksum. Restore only the unrelated recorded
    // token counts while comparing every mapper and serializer byte.
    let restore_page_facts = |mut wire: Value, recorded: &Value| {
        for (part, recorded) in wire["parts"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .zip(recorded["parts"].as_array().unwrap())
        {
            assert_eq!(part["id"], recorded["id"]);
            if let Some(value) = recorded.get("tokens") {
                part["tokens"] = value.clone();
            }
        }
        wire
    };
    page["entries"][0] = restore_page_facts(serde_json::to_value(&entry).unwrap(), &original);
    assert_eq!(
        serde_json::to_string_pretty(&page).unwrap() + "\n",
        String::from_utf8(page_bytes).unwrap()
    );
    let notice_bytes = std::fs::read(dir.join("claude-code-notice.json")).unwrap();
    let mut notice: Value = serde_json::from_slice(&notice_bytes).unwrap();
    let carried = notice["entries"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|entry| entry["mid"] == original["mid"])
        .unwrap();
    *carried = restore_page_facts(
        serde_json::to_value(crate::neutral::compact(&entry)).unwrap(),
        carried,
    );
    assert_eq!(
        serde_json::to_string_pretty(&notice).unwrap() + "\n",
        String::from_utf8(notice_bytes).unwrap()
    );
}

#[tokio::test]
async fn fixed_claude_journal_facts_flow_through_entry_page_and_notice() {
    use crate::runner::store::harness_content::HarnessContent;
    use cortexkit_role_llm_runner::read::HostPart;
    use std::sync::Arc;

    struct JournalFacts;
    impl HarnessContent for JournalFacts {
        fn profile(&self) -> &'static str {
            crate::compaction::ANTHROPIC_SERIALIZER_PROFILE
        }
        fn messages(&self, _: &[&str]) -> Result<std::collections::HashMap<String, Value>, String> {
            panic!("the fixed host supplies message bodies")
        }
        fn host_parts(
            &self,
            mids: &[&str],
        ) -> Result<std::collections::HashMap<String, Vec<HostPart>>, String> {
            Ok(mids
                .iter()
                .filter(|id| **id == mid(1))
                .map(|id| {
                    (
                        (*id).to_owned(),
                        vec![
                            HostPart::new("1").with_host_code("interrupted"),
                            HostPart::new("2"),
                        ],
                    )
                })
                .collect())
        }
    }
    let mut rig = Rig::new(Shape::ClaudeCode, Shape::ClaudeCode.prompt(0, 1_000)).await;
    record_host_parts_notices(&rig, "claude-code");
    rig.runner
        .store
        .install_test_reader(&rig.key, Arc::new(JournalFacts));
    rig.mc.unrecorded.store(false, Ordering::Relaxed);
    rig.mc
        .provides
        .lock()
        .unwrap()
        .push(COMPACTION_HOST_PARTS_PROVIDES.into());
    let (system, tools) = surface();
    rig.step(&system, &tools).await;
    let row = json!({"id": mid(1), "type": "message", "role": "user", "time": {"created": 2_000},
        "message": {"role": "user", "content": [
            {"type": "text", "text": "The person's stopped prompt.\n"},
            {"type": "text", "text": "[Request interrupted by user]\n"},
            {"type": "text", "text": "An uncoded host note that a summary must retain."}]}});
    rig.push(row);
    rig.step(&system, &tools).await;
    rig.runner.compaction_notify(&rig.key).await.unwrap();
    let page = page(&rig).await;
    let notice = rig.mc.calls_to("compaction.notice").last().unwrap()["params"].clone();
    let expected = json!([{"part": "1", "host_code": "interrupted"}]);
    assert_eq!(page["entries"][1]["host_parts"], expected);
    assert_eq!(notice["entries"][0]["host_parts"], expected);
    let stopped = json!({"digest":"4d60cd1656735501c1c02a46fca2c8010edc06f7b4c6091745c86c67c2c7d180","host_parts":[{"host_code":"interrupted","part":"1"}],"mid":"msg_00000001","ordinal":2,"parts":[{"digest":"0a64833c84ebb9496db7dd023000d8ede2153750b973d666b1a246aec037f599","id":"0","kind":"text","tag":2,"text":"The person's stopped prompt.\n","tokens":{"count":14}},{"digest":"14dfd913950fb2263fb3d91573cacd0c6efd018502de1e474a545c17337133d9","id":"1","kind":"text","tag":3,"text":"[Request interrupted by user]\n","tokens":{"count":14}},{"digest":"96fdbffdbe0ffcd0498ffb962c7e279bf988788c4e0ccbf458cca78fd083354e","id":"2","kind":"text","tag":4,"text":"An uncoded host note that a summary must retain.","tokens":{"count":19}}],"role":"user","written_at":2000});
    let first = json!({"digest":"c1afe98196ea4fd075a34faac1203a1c0a0995efcec45afee01f809e45edb30d","mid":"msg_00000000","ordinal":1,"parts":[{"digest":"70b0d76415869fe2f1dc5077911e1e505b78dd492d8ffd420301862d5bb0e447","id":"0","kind":"text","tag":1,"text":"[0] the each message window entries and maps request from into provider keeps plans runner reads request entries window provider window provider keeps plans cut entries keeps after keeps maps each message cut after each message view message cut after view reads into reads keeps from into provider an","tokens":{"count":83}}],"role":"user","written_at":1000});
    let newest = json!({"digest":"4d60cd1656735501c1c02a46fca2c8010edc06f7b4c6091745c86c67c2c7d180","mid":"msg_00000001","ordinal":2});
    assert_eq!(
        page,
        json!({"entries": [first, stopped], "head": {"newest": newest}, "token_family": "claude-v5/1", "token_family_exact": true})
    );
    assert_eq!(
        notice,
        json!({"conditions":{"context_window":1000000,"model":{"model":"claude-opus-5","provider":"anthropic"},"output_reserve":32000,"rules":{"history_edit_cost":"suffix","signed_parts":"none"},"system_tokens":{"count":5965,"exact":false},"tools_tokens":{"count":10047,"exact":false}},"entries":[stopped],"newest":newest,"seq":1,"token_family":"claude-v5/1","token_family_exact":true})
    );
    record_host_parts_page(&mut rig, "claude-code", &system, &tools).await;
}

#[test]
fn published_host_row_samples_decode_with_the_pinned_contracts_and_agree() {
    let vectors = std::path::Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../thalamus-harness-module"
    ))
    .join("test-vectors");
    // OpenCode 2's samples come from the second recording. In the first one the read and
    // tag-read samples named the continuation row's text by its stored key, `text`, which
    // a reader of the llm-runner contract cannot match: that contract's projection keys
    // the part `0`. The first folder was published, so it stays as it is.
    let dir = vectors.join("host-rows-v2");
    let load = |name: &str| -> Value {
        serde_json::from_slice(&std::fs::read(dir.join(name)).unwrap()).unwrap()
    };
    let page = load("opencode2-entries.json");
    let legacy = load("opencode2-entries-legacy.json");
    let typed: cortexkit_role_compaction::read::ReadPage =
        serde_json::from_value(page.clone()).unwrap();
    assert_eq!(without_marks(page), legacy);
    for entry in typed.entries {
        assert_eq!(
            entry.digest,
            cortexkit_role_compaction::read::entry_digest(
                entry.role.clone(),
                entry.notice.as_ref(),
                &entry.parts
            )
        );
        let code = entry.host_parts[0].host_code.as_deref().unwrap();
        // The compaction entry names the part by its stored key.
        let compaction_fact = serde_json::to_value(&entry.host_parts).unwrap();
        assert_eq!(
            compaction_fact,
            json!([{"part": "text", "host_code": code}])
        );
        // The read entry names it by the projection's key, and passes the llm-runner
        // contract's own check against the row projected from its body.
        let read = load(&format!("{code}-read.json"));
        let typed_read: cortexkit_role_llm_runner::read::ReadMessage =
            serde_json::from_value(read.clone()).unwrap();
        assert_eq!(read["mid"], entry.mid);
        assert_eq!(
            read["host_parts"],
            json!([{"part": "0", "host_code": code}])
        );
        let projected = cortexkit_role_llm_runner::display::project(
            crate::compaction::OPENCODE2_SERIALIZER_PROFILE,
            &read["message"],
            None,
        )
        .unwrap();
        let keys: Vec<&str> = projected.parts.iter().map(|part| part.part()).collect();
        typed_read.check_host_parts(&projected.role, &keys).unwrap();
        let display = load(&format!("{code}-display.json"));
        let _: cortexkit_role_llm_runner::display::DisplayRow =
            serde_json::from_value(display.clone()).unwrap();
        assert_eq!(display["parts"][0]["text"], read["message"]["text"]);
        assert_eq!(display["parts"][0]["host_code"], code);
        assert_eq!(display["parts"][0]["part"], read["host_parts"][0]["part"]);
        let tag = load(&format!("{code}-tag-read.json"));
        let _: cortexkit_role_llm_runner::read::TagReadAnswer =
            serde_json::from_value(tag.clone()).unwrap();
        assert_eq!(tag["entry"]["mid"], read["mid"]);
        assert_eq!(tag["entry"]["host_parts"], read["host_parts"]);
        assert_eq!(tag["host_code"], code);
        let notice = load(&format!("{code}-notice.json"));
        let _: cortexkit_role_compaction::notice::NoticeRequest =
            serde_json::from_value(notice.clone()).unwrap();
        assert!(notice["entries"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["mid"] == read["mid"] && row["host_parts"] == compaction_fact));
    }
    // Claude Code's samples are compaction bodies only, and compaction names parts by
    // their stored keys, so the first folder's files are right as they are.
    let dir = vectors.join("host-rows-v1");
    let load = |name: &str| -> Value {
        serde_json::from_slice(&std::fs::read(dir.join(name)).unwrap()).unwrap()
    };
    let page = load("claude-code-entries.json");
    let _: cortexkit_role_compaction::read::ReadPage =
        serde_json::from_value(page.clone()).unwrap();
    let notice = load("claude-code-notice.json");
    let _: cortexkit_role_compaction::notice::NoticeRequest =
        serde_json::from_value(notice.clone()).unwrap();
    assert_eq!(
        page["entries"][0]["host_parts"],
        json!([{"part": "1", "host_code": "interrupted"}])
    );
    assert!(notice["entries"]
        .as_array()
        .unwrap()
        .iter()
        .any(|entry| entry["mid"] == page["entries"][0]["mid"]
            && entry["host_parts"] == page["entries"][0]["host_parts"]));
}

fn rows() -> Vec<Value> {
    [CONTINUED_AFTER_INTERRUPTION_TEXT, CONTINUED_AFTER_OUTPUT_LIMIT_TEXT,
        CONTINUED_AFTER_RESTART_TEXT].into_iter().enumerate().map(|(n, text)| {
        json!({"id": mid(n), "type": "synthetic", "text": text, "time": {"created": n + 1}})
    }).collect()
}

async fn page(rig: &Rig) -> Value {
    rig.runner
        .compaction_serve(
            &rig.provider,
            "session.entries",
            json!({"select": {"by": "after"}, "detail": "full"}),
        )
        .await
        .unwrap()
}

fn steer_row(n: usize, message: &Value) -> Value {
    json!({"type":"message", "role":message["role"], "id":mid(n),
        "time":{"created":2_000 + n}, "message":message})
}

fn push_steer_rows(rig: &Rig, sender: &str) -> (Value, Value) {
    use cortexkit_role_llm_runner::attribution::host_frames::{
        CLAUDE_CODE_MID_TURN_HEAD as HEAD, CLAUDE_CODE_MID_TURN_TAIL as TAIL,
    };
    let first: Value = serde_json::from_str(include_str!(
        "../../../../thalamus-harness-module/test-vectors/steer-frame-claude-code-v1/steer-4/stored-message.json"
    ))
    .unwrap();
    let words = "The user sent a new message while you were working:\nhello";
    let broken = json!({"role":"system", "content":format!("{HEAD}{words}{TAIL}!")});
    rig.push(steer_row(1, &first));
    rig.push(steer_row(2, &first)); // The wrapper matches, but no send landed at this row.
    rig.push(steer_row(3, &broken)); // A send landed here, but the wrapper differs.
    rig.deliver_steer(sender, 1, words);
    rig.deliver_steer(sender, 3, words);
    (first, broken)
}

#[tokio::test]
async fn claude_steer_gate_off_keeps_legacy_wire_bytes() {
    use cortexkit_role_compaction::COMPACTION_HOST_FRAME_PROVIDES;
    use cortexkit_role_llm_runner::read::{MediaMode, ReadMode};
    use serde_json::value::RawValue;
    use sha2::{Digest, Sha256};

    #[derive(serde::Deserialize)]
    struct Page {
        messages: Vec<Box<RawValue>>,
    }
    let mut rig = Rig::new(Shape::ClaudeCode, Shape::ClaudeCode.prompt(0, 1_000)).await;
    rig.runner.legacy_host_frames.store(true, Ordering::Relaxed);
    rig.mc
        .provides
        .lock()
        .unwrap()
        .push(COMPACTION_HOST_FRAME_PROVIDES.into());
    // The captured wire digests below include the original sender ID.
    let sender = "occipital";
    push_steer_rows(&rig, sender);
    use crate::claude_code::stream::prompt_text::{STEER_TAIL, STEER_WRAPPER};
    rig.push(steer_row(
        4,
        &json!({"role":"user", "content":[
            {"type":"tool_result", "tool_use_id":"t", "content":"result"},
            {"type":"text", "text":format!("{STEER_WRAPPER}first{STEER_TAIL}\n")},
            {"type":"text", "text":format!("{STEER_WRAPPER}second{STEER_TAIL}")}
        ]}),
    ));
    rig.deliver_steer(sender, 4, "first");
    rig.deliver_steer_at(sender, 4, 5, json!({"text":"second"}));
    let (system, tools) = surface();
    rig.step(&system, &tools).await;
    rig.index();
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    let read = rig
        .runner
        .page(
            &rig.key,
            &session,
            ReadMode::Range { from_ordinal: 1 },
            10,
            64_000,
            MediaMode::Inline,
            crate::runner::read::ReadOptions {
                display_facts: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let display = rig
        .runner
        .history(
            &rig.provider,
            &json!({"from_mid":mid(1), "limit":10, "form":"display"}),
        )
        .await
        .unwrap();
    let compaction = page(&rig).await;
    let selected = |page: &str, n| {
        let page: Page = serde_json::from_str(page).unwrap();
        page.messages
            .into_iter()
            .find(|wire| serde_json::from_str::<Value>(wire.get()).unwrap()["mid"] == mid(n))
            .unwrap()
    };
    let hash = |wire: &str| format!("{:x}", Sha256::digest(wire.as_bytes()));
    // Captured before list support: the single-frame carrier and the unmarked
    // two-send carrier, in read, display, then compaction wire order.
    for (n, expected) in [
        (
            1,
            [
                "4e6be49a2c11305c8644760bdb681e9df0eb489e35319fa3b87be73579ccbefa",
                "d21a8d2c9b9d7ca0e38e7866b49d67135f0115d91b4a187de4d8485ec29b20bb",
                "ea858ca6d42bd7ecef49bc8c007956dd026d08e5680755c5ebe5a4fbefbd0d93",
            ],
        ),
        (
            4,
            [
                "998ce0fa2387597f43ca9dbc862ee93eae794a4d04a3a687b470506344905fe6",
                "5e7fc6628c72fac82743e5810c953f1059cd353cae17005c2b49d12a5c5deaca",
                "7cedea29ea4d1a668745dc1bbe841eda13511932fef83eb002fc69e2d12eaee6",
            ],
        ),
    ] {
        let mapped = compaction["entries"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["mid"] == mid(n))
            .unwrap();
        let actual = [
            hash(selected(&read, n).get()),
            hash(selected(&display, n).get()),
            hash(&mapped.to_string()),
        ];
        assert_eq!(actual, expected, "changed legacy wire bytes for {}", mid(n));
    }
}

#[tokio::test]
async fn claude_merged_steer_reads_two_host_frames() {
    // Host frame lists are served only with the runner test seams switched on.
    thalamus_harness_runner::test_seams::switch_on();
    use crate::claude_code::stream::prompt_text::{STEER_TAIL, STEER_WRAPPER};
    use cortexkit_role_compaction::{
        COMPACTION_HOST_FRAMES_PROVIDES, COMPACTION_HOST_FRAME_PROVIDES,
    };
    let mut rig = Rig::new(Shape::ClaudeCode, Shape::ClaudeCode.prompt(0, 1_000)).await;
    let message = json!({"role":"user", "content":[
        {"type":"tool_result", "tool_use_id":"t", "content":"result"},
        {"type":"text", "text":format!("{STEER_WRAPPER}first {STEER_TAIL}\n")},
        {"type":"text", "text":format!("{STEER_WRAPPER}second{STEER_TAIL}")}
    ]});
    rig.push(steer_row(1, &message));
    rig.deliver_steer_at("phone-sender", 1, 10, json!({"text":"second"}));
    rig.deliver_steer("phone-sender", 1, "first ");
    let mut broken = message.clone();
    broken["content"][2]["text"] = json!(format!("{STEER_WRAPPER}second{STEER_TAIL}!"));
    rig.push(steer_row(2, &broken));
    rig.deliver_steer("phone-sender", 2, "first ");
    rig.deliver_steer_at("phone-sender", 2, 20, json!({"text":"second"}));
    let mut repeated = message.clone();
    repeated["content"][2]["text"] = json!(format!("{STEER_WRAPPER}first {STEER_TAIL}"));
    rig.push(steer_row(3, &repeated));
    rig.deliver_steer("phone-sender", 3, "first ");
    let (system, tools) = surface();
    rig.step(&system, &tools).await;
    rig.index();
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    let read = rig
        .runner
        .page(
            &rig.key,
            &session,
            cortexkit_role_llm_runner::read::ReadMode::Range { from_ordinal: 1 },
            10,
            64_000,
            cortexkit_role_llm_runner::read::MediaMode::Inline,
            crate::runner::read::ReadOptions {
                display_facts: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let read: Value = serde_json::from_str(&read).unwrap();
    let messages = read["messages"].as_array().unwrap();
    let at = |n| {
        messages
            .iter()
            .find(|entry| entry["mid"] == mid(n))
            .unwrap()
    };
    let expected = json!([
        {"part":1, "code":"claude_code_mid_turn", "head_bytes":52, "tail_bytes":233},
        {"part":2, "code":"claude_code_mid_turn", "head_bytes":52, "tail_bytes":232},
    ]);
    assert_eq!(at(1)["host_frames"], expected);
    assert!(at(1).get("host_frame").is_none());
    assert_eq!(at(1)["message"], message);
    for (n, original) in [(2, broken), (3, repeated)] {
        assert_eq!(at(n)["host_frames"], json!([expected[0]]), "{}", at(n));
        assert_eq!(at(n)["message"], original);
    }

    let display = rig
        .runner
        .history(
            &rig.provider,
            &json!({"from_mid":mid(2), "limit":1, "form":"display"}),
        )
        .await
        .unwrap();
    let display: Value = serde_json::from_str(&display).unwrap();
    let row = &display["messages"][0]["row"];
    assert_eq!(row["host_frames"], json!([expected[0]]));
    assert_eq!(row["text"], "first ");
    assert_eq!(
        row["parts"][4],
        json!({"part":"2", "type":"text", "text":at(2)["message"]["content"][2]["text"]})
    );

    let base_caps = rig.mc.provides.lock().unwrap().clone();
    for (single, list) in [(false, false), (true, false), (false, true), (true, true)] {
        let mut caps = base_caps.clone();
        for (enabled, cap) in [
            (single, COMPACTION_HOST_FRAME_PROVIDES),
            (list, COMPACTION_HOST_FRAMES_PROVIDES),
        ] {
            if enabled {
                caps.push(cap.into());
            }
        }
        *rig.mc.provides.lock().unwrap() = caps;
        rig.compaction()
            .sessions
            .setup_again(&rig.key)
            .await
            .unwrap();
        rig.step(&system, &tools).await;
        for detail in ["full", "compact"] {
            let compaction = rig
                .runner
                .compaction_serve(
                    &rig.provider,
                    "session.entries",
                    json!({"select":{"by":"mids", "mids":[mid(1), mid(2)]}, "detail":detail}),
                )
                .await
                .unwrap();
            let multi = &compaction["entries"][0];
            let partial = &compaction["entries"][1];
            assert_eq!(multi["mid"], mid(1));
            assert_eq!(partial["mid"], mid(2));
            assert_eq!(multi.get("host_frames").is_some(), list, "{multi}");
            assert!(multi.get("host_frame").is_none(), "{multi}");
            assert_eq!(partial.get("host_frames").is_some(), list, "{partial}");
            assert_eq!(
                partial.get("host_frame").is_some(),
                single && !list,
                "{partial}"
            );
            if list {
                assert_eq!(
                    multi["host_frames"],
                    json!([
                        {"part":"1", "code":"claude_code_mid_turn", "head_bytes":52, "tail_bytes":233},
                        {"part":"2", "code":"claude_code_mid_turn", "head_bytes":52, "tail_bytes":232},
                    ])
                );
                assert_eq!(partial["host_frames"], json!([multi["host_frames"][0]]));
            }
        }
    }
}

#[tokio::test]
async fn claude_merged_steer_requires_the_matching_step_and_is_not_a_compaction_notice() {
    // Host frame lists are served only with the runner test seams switched on.
    thalamus_harness_runner::test_seams::switch_on();
    use crate::claude_code::stream::prompt_text::{STEER_TAIL, STEER_WRAPPER};
    use cortexkit_role_compaction::COMPACTION_HOST_FRAME_PROVIDES;
    let mut rig = Rig::new(Shape::ClaudeCode, Shape::ClaudeCode.prompt(0, 1_000)).await;
    rig.mc
        .provides
        .lock()
        .unwrap()
        .push(COMPACTION_HOST_FRAME_PROVIDES.into());
    let wrapped = format!("{STEER_WRAPPER}go on{STEER_TAIL}");
    let message = json!({"role":"user", "content":[
        {"type":"tool_result", "tool_use_id":"t", "content":"result"},
        {"type":"text", "text":wrapped}
    ]});
    for n in 1..5 {
        rig.push(steer_row(n, &message));
    }
    rig.deliver_steer("phone-sender", 1, "go on");
    rig.deliver_steer("phone-sender", 2, "other words");
    rig.deliver_notice("phone-sender", 4);
    let (system, tools) = surface();
    rig.step(&system, &tools).await;
    let compaction = page(&rig).await;
    let raw = compaction["entries"].as_array().unwrap();
    let at = |n| raw.iter().find(|entry| entry["mid"] == mid(n)).unwrap();
    assert_eq!(at(1)["host_frame"]["part"], "1", "{compaction}");
    assert!(at(1).get("notice").is_none(), "{compaction}");
    for n in 2..5 {
        assert!(at(n).get("host_frame").is_none(), "{compaction}");
    }
    assert!(at(4).get("notice").is_some(), "{compaction}");

    rig.index();
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    let read = rig
        .runner
        .page(
            &rig.key,
            &session,
            cortexkit_role_llm_runner::read::ReadMode::Range { from_ordinal: 1 },
            10,
            64_000,
            cortexkit_role_llm_runner::read::MediaMode::Inline,
            crate::runner::read::ReadOptions {
                display_facts: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let read: Value = serde_json::from_str(&read).unwrap();
    let rows = read["messages"].as_array().unwrap();
    let at = |n| rows.iter().find(|entry| entry["mid"] == mid(n)).unwrap();
    assert_eq!(at(1)["host_frames"][0]["part"], 1, "{read}");
    assert_eq!(at(1)["sender"], "phone-sender", "{read}");
    assert_eq!(at(1)["message"], message, "{read}");
    for n in 2..5 {
        assert!(at(n).get("host_frames").is_none(), "{read}");
    }
}

#[tokio::test]
async fn claude_steer_frames_require_a_landing_and_provider_declaration() {
    // Host frame lists are served only with the runner test seams switched on.
    thalamus_harness_runner::test_seams::switch_on();
    use cortexkit_role_compaction::{
        COMPACTION_HOST_FRAMES_PROVIDES, COMPACTION_HOST_FRAME_PROVIDES,
    };
    use cortexkit_role_llm_runner::attribution::host_frames::CLAUDE_CODE_MID_TURN_TAIL as TAIL;

    let mut rig = Rig::new(Shape::ClaudeCode, Shape::ClaudeCode.prompt(0, 1_000)).await;
    rig.mc.unrecorded.store(false, Ordering::Relaxed);
    let (system, tools) = surface();
    rig.step(&system, &tools).await;
    let (first, broken) = push_steer_rows(&rig, "phone-sender");
    rig.step(&system, &tools).await;
    rig.runner.compaction_notify(&rig.key).await.unwrap();
    let legacy = page(&rig).await;
    assert!(legacy["entries"][1].get("host_frame").is_none());
    let legacy_notices = rig.mc.calls_to("compaction.notice");
    let legacy_steer = legacy_notices
        .iter()
        .flat_map(|notice| notice["params"]["entries"].as_array().unwrap())
        .find(|entry| entry["mid"] == mid(1))
        .expect("legacy provider received the steer entry");
    assert!(legacy_steer.get("host_frame").is_none());

    rig.mc
        .provides
        .lock()
        .unwrap()
        .push(COMPACTION_HOST_FRAME_PROVIDES.into());
    rig.compaction()
        .sessions
        .setup_again(&rig.key)
        .await
        .unwrap();
    rig.step(&system, &tools).await;
    let expected =
        json!({"part":"0", "code":"claude_code_mid_turn", "head_bytes":52, "tail_bytes":232});
    let full = page(&rig).await;
    let mut full_without_fact = full.clone();
    assert_eq!(
        full_without_fact["entries"][1]
            .as_object_mut()
            .unwrap()
            .remove("host_frame"),
        Some(expected.clone())
    );
    assert_eq!(
        full_without_fact, legacy,
        "the frame is the only transcript difference"
    );
    assert_eq!(full["entries"][1]["role"], "system");
    assert_eq!(full["entries"][1]["parts"][0]["text"], first["content"]);
    assert_eq!(full["entries"][3]["parts"][0]["text"], broken["content"]);
    assert!(full["entries"][2].get("host_frame").is_none());
    assert!(full["entries"][3].get("host_frame").is_none());
    let compact = rig
        .runner
        .compaction_serve(
            &rig.provider,
            "session.entries",
            json!({"select":{"by":"after"},"detail":"compact"}),
        )
        .await
        .unwrap();
    assert_eq!(compact["entries"][1]["host_frame"], expected);

    rig.mc
        .provides
        .lock()
        .unwrap()
        .push(COMPACTION_HOST_FRAMES_PROVIDES.into());
    rig.compaction()
        .sessions
        .setup_again(&rig.key)
        .await
        .unwrap();
    rig.step(&system, &tools).await;
    let second: Value = serde_json::from_str(include_str!(
        "../../../../thalamus-harness-module/test-vectors/steer-frame-claude-code-v1/steer-5/stored-message.json"
    ))
    .unwrap();
    rig.push(steer_row(4, &second));
    rig.deliver_steer(
        "phone-sender",
        4,
        &format!("And my message ends with Claude Code's paragraph:{TAIL}"),
    );
    rig.step(&system, &tools).await;
    rig.runner.compaction_notify(&rig.key).await.unwrap();
    let notices = rig.mc.calls_to("compaction.notice");
    let noticed = notices
        .iter()
        .filter_map(|notice| notice["params"]["entries"].as_array())
        .flatten()
        .find(|entry| entry["mid"] == mid(4))
        .expect("new entry received in a notice");
    assert!(noticed.get("host_frame").is_none());
    assert_eq!(noticed["host_frames"], json!([expected]));
}

#[tokio::test]
async fn claude_steer_reads_keep_mismatched_or_unrecorded_wrapper_whole() {
    // Host frame lists are served only with the runner test seams switched on.
    thalamus_harness_runner::test_seams::switch_on();
    use cortexkit_role_llm_runner::read::{MediaMode, ReadMode};

    let rig = Rig::new(Shape::ClaudeCode, Shape::ClaudeCode.prompt(0, 1_000)).await;
    let (first, broken) = push_steer_rows(&rig, "phone-sender");
    rig.index();
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    for display_facts in [true, false] {
        let read = rig
            .runner
            .page(
                &rig.key,
                &session,
                ReadMode::Range { from_ordinal: 1 },
                10,
                64_000,
                MediaMode::Inline,
                crate::runner::read::ReadOptions {
                    display_facts,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let read: Value = serde_json::from_str(&read).unwrap();
        let entries = read["messages"].as_array().unwrap();
        let find = |n| entries.iter().find(|entry| entry["mid"] == mid(n)).unwrap();
        let recognized = find(1);
        assert_eq!(recognized["role"], "user");
        assert_eq!(recognized["message"], first);
        assert_eq!(
            recognized.get("host_frames").is_some(),
            display_facts,
            "{read}"
        );
        assert_eq!(
            recognized.get("host_parts").is_some(),
            display_facts,
            "{read}"
        );
        assert!(find(2).get("host_frames").is_none());
        assert!(find(3).get("host_frames").is_none());
        assert!(find(3).get("host_parts").is_none());
        assert_eq!(find(3)["message"], broken);
    }
}

#[tokio::test]
async fn claude_steer_read_attributes_a_digest_only_receipt_to_the_sender() {
    // Host frame lists are served only with the runner test seams switched on.
    thalamus_harness_runner::test_seams::switch_on();
    use cortexkit_role_llm_runner::read::{MediaMode, ReadMode};

    let rig = Rig::new(Shape::ClaudeCode, Shape::ClaudeCode.prompt(0, 1_000)).await;
    let message: Value = serde_json::from_str(include_str!(
        "../../../../thalamus-harness-module/test-vectors/steer-frame-claude-code-v1/steer-4/stored-message.json"
    ))
    .unwrap();
    rig.push(steer_row(1, &message));
    rig.deliver_steer_request(
        "phone-sender",
        1,
        json!({"text":"",
        "text_sha256":"894689b312bd4ecb45eda0f57f9abbac9ab34167022d87654767f8d569247cd0"}),
    );
    rig.push(steer_row(2, &message));
    rig.deliver_steer_request(
        "phone-sender",
        2,
        json!({
        "text":"The user sent a new message while you were working:\nhello",
        "text_sha256":"ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"}),
    );
    rig.index();
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    let read = rig
        .runner
        .page(
            &rig.key,
            &session,
            ReadMode::Range { from_ordinal: 1 },
            10,
            64_000,
            MediaMode::Inline,
            crate::runner::read::ReadOptions {
                display_facts: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let read: Value = serde_json::from_str(&read).unwrap();
    let entries = read["messages"].as_array().unwrap();
    let find = |n| entries.iter().find(|entry| entry["mid"] == mid(n)).unwrap();
    assert_eq!(find(1)["role"], "user");
    assert_eq!(find(1)["message"], message);
    assert_eq!(find(1)["host_frames"][0]["code"], "claude_code_mid_turn");
    assert_eq!(find(2)["role"], "system");
    assert!(find(2).get("host_frames").is_none());
}

// Keep original wire bodies for checking a compaction reader independently of the
// runner. Parsing below selects notices to keep; the recorded bytes are never rebuilt.
struct RecordingHostPartsRoutes {
    inner: std::sync::Arc<dyn crate::neutral::route::SessionRoutes>,
    path: std::path::PathBuf,
}

struct RecordingHostPartsRoute {
    inner: Box<dyn crate::neutral::provider::Route>,
    path: std::path::PathBuf,
}

impl crate::neutral::route::SessionRoutes for RecordingHostPartsRoutes {
    fn compaction(
        &self,
        provider: &str,
        harness: &str,
        session: &str,
        scope: crate::management::SessionScope,
    ) -> Box<dyn crate::neutral::provider::Route> {
        Box::new(RecordingHostPartsRoute {
            inner: self.inner.compaction(provider, harness, session, scope),
            path: self.path.clone(),
        })
    }

    fn hooks(
        &self,
        provider: &str,
        harness: &str,
        session: &str,
        scope: crate::management::SessionScope,
    ) -> Box<dyn crate::neutral::provider::Route> {
        self.inner.hooks(provider, harness, session, scope)
    }
}

#[async_trait::async_trait]
impl crate::neutral::provider::Route for RecordingHostPartsRoute {
    async fn call(
        &self,
        body: Vec<u8>,
        deadline: std::time::Duration,
    ) -> Result<Vec<u8>, crate::neutral::provider::CallError> {
        let call: Value = serde_json::from_slice(&body).unwrap();
        if call["method"] == "compaction.notice"
            && call["params"]["entries"].as_array().is_some_and(|entries| {
                entries
                    .iter()
                    .any(|entry| entry.get("host_parts").is_some())
            })
        {
            std::fs::write(&self.path, &body).unwrap();
        }
        self.inner.call(body, deadline).await
    }

    async fn provides(&self, capability: &str) -> Result<bool, String> {
        self.inner.provides(capability).await
    }
}

fn host_parts_record_dir() -> Option<std::path::PathBuf> {
    let dir = std::env::var_os("THALAMUS_RECORD_DIR")?;
    let dir = std::path::Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../thalamus-harness-module"
    ))
    .join("../..")
    .join(dir);
    std::fs::create_dir_all(&dir).unwrap();
    Some(dir)
}

fn record_host_parts_notices(rig: &Rig, host: &str) {
    let Some(dir) = host_parts_record_dir() else {
        return;
    };
    let mut slot = rig.runner.compaction.write().unwrap();
    let compaction = std::sync::Arc::get_mut(slot.as_mut().unwrap()).unwrap();
    compaction.routes = std::sync::Arc::new(RecordingHostPartsRoutes {
        inner: compaction.routes.clone(),
        path: dir.join(format!("{host}-notice.json")),
    });
}

async fn record_host_parts_page(rig: &mut Rig, host: &str, system: &str, tools: &str) {
    let Some(dir) = host_parts_record_dir() else {
        return;
    };
    // Include ordinary conversation beside the host rows in the recorded page.
    // Without recording, leave the test's transcript and assertions untouched.
    rig.prompt();
    rig.reply();
    rig.step(system, tools).await;
    let body =
        br#"{"method":"session.entries","params":{"select":{"by":"after"},"detail":"full"}}"#;
    let reply = Box::pin(rig.runner.dispatch(&rig.provider, body))
        .await
        .unwrap();
    let page: Value = serde_json::from_str(&reply).unwrap();
    let entries = page["entries"].as_array().unwrap();
    assert!(entries
        .iter()
        .any(|entry| entry.get("host_parts").is_some()));
    assert!(entries
        .iter()
        .any(|entry| entry["role"] == "user" && entry.get("host_parts").is_none()));
    assert!(entries.iter().any(|entry| entry["role"] == "assistant"));
    std::fs::write(
        dir.join(format!("{host}-entries-page.json")),
        reply.as_bytes(),
    )
    .unwrap();
}

fn without_marks(mut page: Value) -> Value {
    for entry in page["entries"].as_array_mut().unwrap() {
        entry.as_object_mut().unwrap().remove("host_parts");
    }
    page
}

#[tokio::test]
async fn continuation_host_rows_agree_on_reads_pages_and_notices_only_after_declared_setup() {
    let mut rig = Rig::new(Shape::Opencode2, rows()).await;
    record_host_parts_notices(&rig, "opencode2");
    rig.runner.set_host_parts(true);
    rig.mc.unrecorded.store(false, Ordering::Relaxed);
    rig.mc
        .provides
        .lock()
        .unwrap()
        .push(COMPACTION_HOST_PARTS_PROVIDES.into());
    let before = page(&rig).await;
    assert_eq!(
        before,
        without_marks(before.clone()),
        "no Setup in this process yet"
    );
    let (system, tools) = surface();
    rig.step(&system, &tools).await;
    let after = page(&rig).await;
    assert_eq!(
        before,
        without_marks(after.clone()),
        "marking must move no checksum or part digest"
    );
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    for (n, row) in rows().iter().enumerate() {
        let code = host_code(row).unwrap();
        let read = rig
            .runner
            .host_parts_of(&rig.key, &session, &mid(n), "user", row, false)
            .unwrap();
        // The two contracts name this part differently. A read's fact uses the key the
        // llm-runner projection gives the part, `0`, and must pass that contract's own
        // check against the projected row. The compaction entry uses the stored key.
        assert_eq!(
            serde_json::to_value(&read).unwrap(),
            json!([{"part": "0", "host_code": code}])
        );
        let shown = cortexkit_role_llm_runner::display::project(
            crate::compaction::OPENCODE2_SERIALIZER_PROFILE,
            row,
            None,
        )
        .unwrap();
        let keys: Vec<&str> = shown.parts.iter().map(|part| part.part()).collect();
        let entry: cortexkit_role_llm_runner::read::ReadMessage = serde_json::from_value(
            json!({"ordinal": n + 1, "mid": mid(n), "role": "user", "message": row,
                "host_parts": read}),
        )
        .unwrap();
        entry.check_host_parts(&shown.role, &keys).unwrap();
        assert_eq!(
            after["entries"][n]["host_parts"],
            json!([{"part": "text", "host_code": code}])
        );
        assert_eq!(after["entries"][n]["parts"][0]["id"], "text");
    }
    let n = rig.next();
    let mut row = rows()[0].clone();
    row["id"] = json!(mid(n));
    row["time"]["created"] = json!(n + 1);
    rig.push(row);
    rig.step(&system, &tools).await;
    rig.runner.compaction_notify(&rig.key).await.unwrap();
    let notice = rig.mc.calls_to("compaction.notice").last().unwrap()["params"].clone();
    assert_eq!(
        notice["entries"].as_array().unwrap().last().unwrap()["host_parts"],
        json!([{"part": "text", "host_code": CONTINUED_AFTER_INTERRUPTION}])
    );
    record_host_parts_page(&mut rig, "opencode2", &system, &tools).await;
}

#[tokio::test]
async fn runner_delivered_continuation_words_are_not_host_rows_even_without_a_sender() {
    let mut rig = Rig::new(Shape::Opencode2, rows()).await;
    rig.runner.set_host_parts(true);
    rig.mc
        .provides
        .lock()
        .unwrap()
        .push(COMPACTION_HOST_PARTS_PROVIDES.into());
    rig.deliver_with(
        "prefrontal-core",
        0,
        json!({"ordered": {"modes": [], "sender": null}}),
    );
    let (system, tools) = surface();
    rig.step(&system, &tools).await;
    let served = page(&rig).await;
    assert!(served["entries"][0].get("host_parts").is_none(), "{served}");
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    let facts = rig
        .runner
        .store
        .read(&rig.key, |tx| tx.message_send_facts(&mid(0)))
        .unwrap();
    assert!(facts.wrote_message);
    assert!(facts.sender.is_none());
    assert!(rig
        .runner
        .host_parts_of(
            &rig.key,
            &session,
            &mid(0),
            "user",
            &rows()[0],
            facts.wrote_message
        )
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn undeclared_continuation_pages_and_notices_keep_legacy_bytes_and_request_plan() {
    let mut answers = Vec::new();
    for declares in [false, true] {
        let mut rig = Rig::new(Shape::Opencode2, rows()[..1].to_vec()).await;
        rig.mc.unrecorded.store(false, Ordering::Relaxed);
        if declares {
            rig.mc
                .provides
                .lock()
                .unwrap()
                .push(COMPACTION_HOST_PARTS_PROVIDES.into());
        }
        let (system, tools) = surface();
        rig.step(&system, &tools).await;
        for mut row in rows().into_iter().skip(1) {
            row["time"]["created"] = json!(rig.next() + 1);
            rig.push(row);
        }
        let plan = rig.step(&system, &tools).await;
        rig.runner.compaction_notify(&rig.key).await.unwrap();
        let notice = rig.mc.calls_to("compaction.notice").last().unwrap()["params"].clone();
        answers.push((
            page(&rig).await,
            notice,
            serde_json::to_vec(&plan.plan).unwrap(),
        ));
    }
    assert_eq!(
        serde_json::to_vec(&answers[0].0).unwrap(),
        serde_json::to_vec(&without_marks(answers[1].0.clone())).unwrap()
    );
    assert_eq!(
        serde_json::to_vec(&answers[0].1).unwrap(),
        serde_json::to_vec(&without_marks(answers[1].1.clone())).unwrap()
    );
    assert_eq!(
        answers[0].2, answers[1].2,
        "host facts changed the model's render plan"
    );
}

#[tokio::test]
async fn read_only_host_text_leaves_compaction_page_notice_plan_and_number_bytes_unchanged() {
    use crate::runner::store::harness_content::HarnessContent;
    use cortexkit_role_llm_runner::read::HostPart;
    use std::{collections::HashMap, sync::Arc};

    struct SafetyNote;
    impl HarnessContent for SafetyNote {
        fn profile(&self) -> &'static str {
            crate::compaction::ANTHROPIC_SERIALIZER_PROFILE
        }

        fn messages(&self, _: &[&str]) -> Result<HashMap<String, Value>, String> {
            panic!("the fixed host supplies message bodies")
        }

        fn host_parts(&self, mids: &[&str]) -> Result<HashMap<String, Vec<HostPart>>, String> {
            Ok(mids
                .iter()
                .filter(|id| **id == mid(1))
                .map(|id| {
                    (
                        (*id).to_owned(),
                        vec![HostPart::new("0").with_host_code("safety_stop_note")],
                    )
                })
                .collect())
        }
    }

    for (shape, note) in [
        (
            Shape::Opencode2,
            json!({"id": mid(1), "type": "synthetic", "text": "A background job completed.", "time": {"created": 2_000}}),
        ),
        (
            Shape::ClaudeCode,
            json!({"id": mid(1), "type": "message", "role": "user", "time": {"created": 2_000}, "message": {"role": "user", "content": [{"type": "text", "text": "The safety retry note."}]}}),
        ),
    ] {
        let mut snapshots = Vec::new();
        for reads_mark_host_text in [false, true] {
            let mut rig = Rig::new(shape, shape.prompt(0, 1_000)).await;
            rig.runner.set_host_parts(reads_mark_host_text);
            if shape == Shape::ClaudeCode && reads_mark_host_text {
                rig.runner
                    .store
                    .install_test_reader(&rig.key, Arc::new(SafetyNote));
            }
            rig.mc.unrecorded.store(false, Ordering::Relaxed);
            rig.mc
                .provides
                .lock()
                .unwrap()
                .push(COMPACTION_HOST_PARTS_PROVIDES.into());
            let (system, tools) = surface();
            rig.step(&system, &tools).await;
            rig.push(note.clone());
            let session = rig.runner.session(&rig.key).unwrap().unwrap();
            let body = if shape == Shape::ClaudeCode {
                &note["message"]
            } else {
                &note
            };
            let facts = rig
                .runner
                .host_parts_of(&rig.key, &session, &mid(1), "user", body, false)
                .unwrap();
            let expected = match (reads_mark_host_text, shape) {
                (true, Shape::Opencode2) => vec![HostPart::new("0")],
                (true, Shape::ClaudeCode) => {
                    vec![HostPart::new("0").with_host_code("safety_stop_note")]
                }
                _ => Vec::new(),
            };
            assert_eq!(facts, expected);
            let render = rig.step(&system, &tools).await;
            rig.runner.compaction_notify(&rig.key).await.unwrap();
            let entries = page(&rig).await;
            let notice = rig.mc.calls_to("compaction.notice").last().unwrap()["params"].clone();
            for entry in [&entries["entries"][1], &notice["entries"][0]] {
                assert_eq!(entry["mid"], mid(1));
                assert!(entry.get("host_parts").is_none(), "{entry}");
                assert_eq!(entry["parts"][0]["tag"], 2, "{entry}");
            }
            let numbers = rig.numbers();
            assert!(numbers
                .iter()
                .any(|(tag, _, id, _)| *tag == 2 && *id == mid(1)));
            snapshots.push((
                serde_json::to_vec(&entries).unwrap(),
                serde_json::to_vec(&notice).unwrap(),
                serde_json::to_vec(&render.plan).unwrap(),
                serde_json::to_vec(&numbers).unwrap(),
            ));
        }
        assert_eq!(snapshots[0], snapshots[1], "{shape:?}");
    }
}
