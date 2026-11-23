//! Citations and message attribution on real Claude Code, with an isolated session and
//! a loopback stand-in model. The numbers below are read from bytes the model received.
use super::*;
use crate::runner::test_providers::{attach_to_runner, Mc};
use cortexkit_role_compaction::read::Role;
use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};

pub(super) fn tag_in(request: &Value, words: &str) -> u64 {
    request["messages"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|message| {
            message["content"].as_str().into_iter().chain(
                message["content"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|block| block["text"].as_str()),
            )
        })
        .find(|text| text.contains(words))
        .and_then(|text| text.strip_prefix('§'))
        .and_then(|text| text.split_once('§'))
        .and_then(|(number, _)| number.parse().ok())
        .unwrap_or_else(|| panic!("no numbered {words}: {request}"))
}

fn record(name: &str, value: &Value) {
    let Some(folder) = std::env::var_os("THALAMUS_CC_ATTEST_SAMPLES") else {
        return;
    };
    let text = serde_json::to_string_pretty(value).unwrap() + "\n";
    assert!(pages::private(&text).is_none(), "personal data in {name}");
    std::fs::create_dir_all(&folder).unwrap();
    std::fs::write(PathBuf::from(folder).join(name), text).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.318 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_attest_resolves_view_tags_and_keeps_send_marks() {
    let plans = json!({"attest-call": [
        {"text": "I will cite the person's words.", "tools": [{"name": "mcp__thalamus__echo", "input": {"text": "citation"}}]},
        {"text": "Citation recorded."},
    ]});
    let rig = Rig::start_with("real-claude-code-attest", None, &plans).await;
    let mc = Arc::new(Mc::default());
    attach_to_runner(&rig.runner, &rig.store, &mc);
    let _gateway = rig.through_gateway().await;
    let binding = rig.binding("cc-attest");
    let mut managed = plan();
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let status = rig.turn(&binding, json!({"prompt": "[[script:plain]] the person's original words",
        "send_id": "person", "client_message_id": "person-message-1", "plan": managed, "model": model()})).await;
    assert_eq!(status["state"], "completed", "{status}");
    let provider = super::compaction::provider(&binding);
    let view = View::seal(
        1,
        vec![Edit::new(
            1,
            EditOp::Insert {
                at: InsertAt::Start,
                message: InsertedMessage::new(
                    "attest-summary",
                    Role::User,
                    vec!["A summary before the original messages.".into()],
                ),
            },
        )],
    );
    let applied = rig
        .call(&provider, "session.apply_view", json!({"view": view}))
        .await;
    assert_eq!(applied["answer"], "accepted", "{applied}");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "[[script:attest-call]] a relayed agent notice",
        "send_id": "agent-notice", "notice": true,
        "speaks_for": {"agent_id": "agent-a", "name": "Ada"}}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let request = std::fs::read_to_string(rig.out.join("requests.jsonl"))
        .unwrap()
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|entry| entry["kind"] == "main")
        .map(|entry| serde_json::from_str::<Value>(entry["body"].as_str().unwrap()).unwrap())
        .find(|request| request.to_string().contains("a relayed agent notice"))
        .expect("the tool-making request reached the model");
    assert!(
        request
            .to_string()
            .contains("A summary before the original messages."),
        "{request}"
    );
    let person_tag = tag_in(&request, "the person's original words");
    let notice_tag = tag_in(&request, "a relayed agent notice");
    let page = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 100, "include_display_facts": true}),
        )
        .await;
    let entries = page["messages"].as_array().unwrap();
    let call_key = entries
        .iter()
        .flat_map(|entry| entry["tool_calls"].as_array().into_iter().flatten())
        .find_map(|call| call["call_key"].as_str())
        .expect("the model made a call");
    assert!(call_key.starts_with("msg_"), "{call_key}");
    let person = rig
        .call(
            &binding,
            "session.read",
            json!({"tag": person_tag, "call_key": call_key}),
        )
        .await;
    assert_eq!(person["part"], 0);
    assert_eq!(
        person["entry"]["client_message_id"], "person-message-1",
        "{person}"
    );
    assert_eq!(person["entry"]["sender"], "prefrontal-core", "{person}");
    assert!(
        person["entry"]["message"]
            .to_string()
            .contains("the person's original words"),
        "{person}"
    );
    assert!(person["entry"].get("notice").is_none());
    let notice = rig
        .call(
            &binding,
            "session.read",
            json!({"tag": notice_tag, "call_key": call_key}),
        )
        .await;
    assert_eq!(notice["entry"]["notice"], true, "{notice}");
    assert_eq!(
        notice["entry"]["speaks_for"],
        json!({"agent_id": "agent-a", "name": "Ada"}),
        "{notice}"
    );
    let read = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": notice["entry"]["ordinal"],
        "limit": 1, "include_display_facts": true}),
        )
        .await;
    assert_eq!(read["messages"][0], notice["entry"], "{read}");
    let refusal = rig
        .runner
        .dispatch(
            &binding,
            json!({"method": "session.read",
        "params": {"tag": u64::MAX, "call_key": call_key}})
            .to_string()
            .as_bytes(),
        )
        .await
        .unwrap_err();
    assert_eq!(refusal.code, cortexkit_role_llm_runner::errors::UNKNOWN_TAG);
    record("tag-read.json", &person);
    record("unknown-tag.json", &serde_json::to_value(refusal).unwrap());
    record("read-with-marks.json", &read);
    record(
        "role-describe.json",
        &rig.call(&binding, "role.describe", json!({})).await,
    );
    rig.host.shutdown().await;
}
