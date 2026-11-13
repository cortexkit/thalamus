use std::sync::atomic::Ordering;

use cortexkit_role_compaction::COMPACTION_HOST_PARTS_PROVIDES;
use serde_json::{json, Value};

use super::rig::{mid, surface, Rig, Shape};
use crate::runner::store::entry_codec::opencode2::*;

#[test]
fn published_host_row_samples_decode_with_the_pinned_contracts_and_agree() {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("test-vectors/host-rows-v1");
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
        let read = load(&format!("{code}-read.json"));
        let _: cortexkit_role_llm_runner::read::ReadMessage =
            serde_json::from_value(read.clone()).unwrap();
        assert_eq!(read["mid"], entry.mid);
        assert_eq!(
            read["host_parts"],
            serde_json::to_value(&entry.host_parts).unwrap()
        );
        let display = load(&format!("{code}-display.json"));
        let _: cortexkit_role_llm_runner::display::DisplayRow =
            serde_json::from_value(display.clone()).unwrap();
        assert_eq!(display["parts"][0]["text"], read["message"]["text"]);
        assert_eq!(display["parts"][0]["host_code"], code);
        let tag = load(&format!("{code}-tag-read.json"));
        let _: cortexkit_role_llm_runner::read::TagReadAnswer =
            serde_json::from_value(tag.clone()).unwrap();
        assert_eq!(tag["entry"]["mid"], read["mid"]);
        assert_eq!(tag["host_code"], code);
        let notice = load(&format!("{code}-notice.json"));
        let _: cortexkit_role_compaction::notice::NoticeRequest =
            serde_json::from_value(notice.clone()).unwrap();
        assert!(notice["entries"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["mid"] == read["mid"] && row["host_parts"] == read["host_parts"]));
    }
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

fn without_marks(mut page: Value) -> Value {
    for entry in page["entries"].as_array_mut().unwrap() {
        entry.as_object_mut().unwrap().remove("host_parts");
    }
    page
}

#[tokio::test]
async fn continuation_host_rows_agree_on_reads_pages_and_notices_only_after_declared_setup() {
    let mut rig = Rig::new(Shape::Opencode2, rows()).await;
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
        assert_eq!(
            serde_json::to_value(&read).unwrap(),
            after["entries"][n]["host_parts"]
        );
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
