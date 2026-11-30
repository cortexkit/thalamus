use super::*;
use cortexkit_role_compaction::read::Role;
use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
use cortexkit_role_compaction::COMPACTION_OMITTED_PARTS_PROVIDES;
use std::time::Duration;
use tracing_subscriber::prelude::*;

const SESSION: &str = "ses_omittedparts";
const RESUME: &str = "Continue with the example.";

fn part(entry: &Value) -> Option<&Value> {
    entry["parts"]
        .as_array()?
        .iter()
        .find(|part| part["call_id"] == "call_unrun")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_recounts_after_an_unrun_tool() {
    let reports = super::super::moved_script_marker::Reports::default();
    tracing::subscriber::set_global_default(tracing_subscriber::registry().with(reports.clone()))
        .unwrap();
    let mc = Arc::new(crate::runner::test_providers::Mc::default());
    mc.provides
        .lock()
        .unwrap()
        .push(COMPACTION_OMITTED_PARTS_PROVIDES.into());
    let mut rig = Rig::start_with("real-opencode2-omitted-parts", Some(mc.clone())).await;
    let records = rig.root.join("omitted-parts-step-records");
    std::fs::create_dir_all(rig.root.join("opencode2-server/state")).unwrap();
    std::fs::write(
        rig.root
            .join("opencode2-server/state/thalamus-step-records.json"),
        json!({"until_ms": u64::MAX / 2, "dir": records}).to_string(),
    )
    .unwrap();
    let binding = rig.binding(SESSION);
    let mut provider = binding.clone();
    provider.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".into(),
        "v1".into(),
    )]));
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    let page = json!({"select":{"by":"after"},"detail":"full"});
    let mut managed = plan(&["aft", "prefrontal-core"]);
    managed["compaction_item"] = json!({"provider":"magic-context","preset":"head"});
    let run = started(
        &rig,
        &binding,
        json!({
            "prompt":"CUT_DURING_TOOL_STREAM Check the example.", "send_id":"cut",
            "model":model(), "plan":managed,
        }),
    )
    .await;
    let native = native_of(&rig, &binding);
    let dead = tokio::time::Instant::now() + Duration::from_secs(15);
    let mid = loop {
        if let Some(row) = rows(&rig, &native).into_iter().find(|row| {
            row["content"].as_array().is_some_and(|items| {
                items
                    .iter()
                    .any(|item| item["type"] == "tool" && item["id"] == "call_unrun")
            })
        }) {
            let tool = row["content"]
                .as_array()
                .unwrap()
                .iter()
                .find(|item| item["type"] == "tool")
                .unwrap();
            assert!(
                row["finish"].is_null() && tool["time"]["ran"].is_null(),
                "{row}"
            );
            break row["id"].as_str().unwrap().to_owned();
        }
        assert!(
            tokio::time::Instant::now() < dead,
            "no stored streaming tool: {:?}",
            rows(&rig, &native)
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    };
    let live = tokio::time::timeout(
        Duration::from_secs(10),
        rig.call(&provider, "session.entries", page.clone()),
    )
    .await
    .expect("the live page did not answer");
    assert!(
        !live["entries"]
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| entry["mid"] == mid),
        "{live}"
    );
    let first = live["entries"][0]["mid"].as_str().unwrap();
    let reference = binding.session_ref().unwrap();
    let earlier_numbers = || {
        rig.runner
            .store
            .read(&reference, |tx| tx.message_numbers(&[first]))
            .unwrap()
    };
    let original = earlier_numbers();
    let pid = rig.running.server_pid().await.unwrap();
    assert!(std::process::Command::new("kill")
        .args(["-KILL", &pid.to_string()])
        .status()
        .unwrap()
        .success());
    tokio::time::timeout(Duration::from_secs(40), new_server(&rig, pid))
        .await
        .expect("no replacement host answered");
    let before = tokio::time::timeout(
        Duration::from_secs(10),
        rig.call(&provider, "session.entries", page.clone()),
    )
    .await
    .expect("the page after replacement did not answer");
    let reply = before["entries"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["mid"] == mid)
        .unwrap_or_else(|| panic!("cut reply wasn't read: {before}"));
    let pending = part(reply).expect("the replacement did not expose the unfinished call");
    assert_eq!(pending["status"], "running", "{before}");
    assert!(
        pending["tag"].is_number() && pending["omitted"].is_null(),
        "{before}"
    );
    let next = pending["tag"].as_u64().unwrap();
    let from_ordinal = reply["ordinal"].clone();
    rig.running.driver().bring_in(&native).await.unwrap();
    let status = settle(&rig.runner, &binding, &run, 60).await;
    assert_ne!(status["state"], "completed", "{status}");

    let captured = rig.captures().len();
    let status = rig
        .turn(&binding, json!({"prompt": RESUME, "send_id":"resume"}))
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let requests = rig.captures();
    let messages = requests[captured]["body"]["messages"].to_string();
    assert!(
        messages.contains(&format!("\u{a7}{next}\u{a7} {RESUME}")),
        "{messages}"
    );
    assert!(!messages.contains("call_unrun"), "{messages}");

    let notice = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if let Some(notice) = mc.calls_to("compaction.notice").into_iter().find(|notice| {
                let params = &notice["params"];
                params["entries"].as_array().is_some_and(|entries| {
                    entries.iter().any(|entry| {
                        entry["mid"] == mid
                            && part(entry).is_some_and(|part| part["omitted"] == true)
                    }) && entries
                        .iter()
                        .any(|entry| entry["parts"].to_string().contains(RESUME))
                }) && params["events"].as_array().is_some_and(|events| {
                    events.contains(
                        &json!({"event":"transcript_changed","from_ordinal":from_ordinal}),
                    )
                })
            }) {
                break notice;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("no settlement notice: {:?}", mc.calls.lock().unwrap()));

    let after = rig.call(&provider, "session.entries", page.clone()).await;
    let omitted = after["entries"]
        .as_array()
        .unwrap()
        .iter()
        .find_map(part)
        .unwrap();
    assert_eq!(omitted["omitted"], true, "{after}");
    assert!(
        omitted["tag"].is_null() && omitted["tokens"].is_null(),
        "{omitted}"
    );
    assert_eq!(earlier_numbers(), original);
    let resume_mid = after["entries"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["parts"][0]["text"] == RESUME && entry["parts"][0]["tag"] == next)
        .expect("the resumed prompt took the freed number")["mid"]
        .as_str()
        .unwrap();

    rig.restart().await;
    let captured = rig.captures().len();
    let status = rig
        .turn(
            &binding,
            json!({"prompt":"EACH_TOOL Check the result again.", "send_id":"restart"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let messages = rig.captures()[captured]["body"]["messages"].to_string();
    assert!(
        messages.contains(&format!("\u{a7}{next}\u{a7} {RESUME}")),
        "{messages}"
    );
    assert!(!messages.contains("call_unrun"), "{messages}");
    let setups = mc.calls_to("compaction.setup");
    assert!(setups.len() >= 2, "{setups:?}");

    let calls: Vec<String> = rig.store.with_read(|conn| {
        conn.prepare("SELECT call_key FROM harness_runner_tool_call WHERE session_ref=?1 ORDER BY changed_at")?
            .query_map([&reference], |row| row.get(0))?.collect()
    }).unwrap();
    let call_key = calls
        .iter()
        .find(|key| key.ends_with("/call_each"))
        .expect("the restarted request ran a tool");
    let read = rig
        .call(
            &binding,
            "session.read",
            json!({"tag":next,"call_key":call_key}),
        )
        .await;
    assert_eq!(read["entry"]["mid"], resume_mid, "{read}");

    let view = View::seal(
        1,
        vec![
            Edit::new(
                1,
                EditOp::Insert {
                    at: InsertAt::Start,
                    message: InsertedMessage::new(
                        "head",
                        Role::User,
                        vec!["Checked the example.".into()],
                    ),
                },
            ),
            Edit::new(
                1,
                EditOp::Cut {
                    through: resume_mid.into(),
                },
            ),
        ],
    );
    let accepted = rig
        .call(&provider, "session.apply_view", json!({"view":view}))
        .await;
    assert_eq!(accepted["answer"], "accepted", "{accepted}");
    let status = rig
        .turn(
            &binding,
            json!({"prompt":"Finish the example.","send_id":"apply-cut"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let precut = rig
        .call(
            &provider,
            "session.entries",
            json!({"select":{"by":"tags","tags":[next]},"detail":"full"}),
        )
        .await;
    assert_eq!(precut["head"]["applied_view"]["version"], 1, "{precut}");
    assert_eq!(precut["entries"][0]["mid"], resume_mid, "{precut}");
    assert_eq!(precut["entries"][0]["parts"][0]["tag"], next, "{precut}");
    let read_again = rig
        .call(
            &binding,
            "session.read",
            json!({"tag":next,"call_key":call_key}),
        )
        .await;
    assert_eq!(read_again, read);
    {
        let comparisons = reports.0.lock().unwrap();
        let own: Vec<_> = comparisons
            .iter()
            .filter(|fields| fields.get("session").is_some_and(|id| id == &native))
            .collect();
        assert!(
            own.iter()
                .filter(|fields| fields["message"] == "step numbers")
                .count()
                >= 3,
            "{comparisons:?}"
        );
        assert!(
            !own.iter()
                .any(|fields| fields["message"] == "step numbers differ"),
            "{comparisons:?}"
        );
    }

    if let Some(dir) = std::env::var_os("THALAMUS_OMITTED_PARTS_SAMPLES") {
        let dir = std::path::PathBuf::from(dir);
        std::fs::create_dir_all(&dir).unwrap();
        for (file, value) in [
            ("entries.json", after),
            ("notice.json", notice),
            ("setup.json", setups.last().unwrap().clone()),
        ] {
            std::fs::write(
                dir.join(file),
                format!("{}\n", serde_json::to_string_pretty(&value).unwrap()),
            )
            .unwrap();
        }
    }
    rig.running.shutdown().await;
}
