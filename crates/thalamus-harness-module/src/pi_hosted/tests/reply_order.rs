//! A Pi head's reply as its readers see it when the reply's lifecycle reaches the module
//! before the entry that stores it. Pi's extension sends a turn's lifecycle ahead of the
//! entries that store the turn (`head/compose.ts`), so a reader never sees a run end
//! ahead of the reply it streamed; this shows what a reader sees between the two.

use crate::bridge::shim_v4::{self, Batch, EventBatch, Message, WindowIngest};
use crate::pi_head::open::{listen, tests as open_tests};
use serde_json::{json, Value};

const SESSION: &str = "pi-reply-order";

fn entry(id: &str, parent: Option<&str>, message: Value) -> Value {
    json!({"type": "message", "id": id, "parentId": parent,
        "timestamp": "2026-11-07T10:00:00.000Z", "message": message})
}

fn handed(entry: &Value) -> Message {
    Message {
        mid: entry["id"].as_str().unwrap().to_owned(),
        digest: crate::runner::store::transcript::digest(entry),
        edit: None,
        message: entry.clone(),
        tags: vec![],
        live: false,
        point_read: false,
        tag_rendered: Some(false),
    }
}

/// The reply's `message_finished` goes out to readers as soon as it arrives, with the
/// ordinal the runner has for the reply then: none, since the entry that stores it hasn't
/// arrived. A reader acting on it in that gap, as one reading the reply's row by its id
/// does, is refused `unknown_mid`; once the entry arrives the row reads, and no frame
/// gives the reply's ordinal afterwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reply_finished_before_its_entry_arrives_has_no_ordinal_and_no_row_yet() {
    let f = open_tests::fixture();
    let dir = tempfile::tempdir().unwrap();
    // The module's attach token, as the discovery file gives it to Pi's extension.
    let discovery = dir.path().join("discovery.json");
    let _listener = listen(f.endpoint.clone(), discovery.clone()).await.unwrap();
    let boot = serde_json::from_slice::<Value>(&std::fs::read(&discovery).unwrap()).unwrap()
        ["token"]
        .as_str()
        .unwrap()
        .to_owned();
    // Pi's journal, holding the turn's prompt and its reply, as Pi wrote them.
    let prompt = entry(
        "entry-prompt",
        None,
        json!({"role": "user", "content": [{"type": "text", "text": "hello"}], "timestamp": 1}),
    );
    let reply = entry(
        "entry-reply",
        Some("entry-prompt"),
        json!({"role": "assistant", "content": [{"type": "text", "text": "hi there"}],
            "stopReason": "stop", "provider": "test", "model": "pi-model", "timestamp": 2,
            "usage": {"input": 1, "output": 1, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 2}}),
    );
    let file = dir.path().join("pi.jsonl");
    let header = json!({"type": "session", "version": 3, "id": SESSION,
        "timestamp": "2026-11-07T10:00:00.000Z", "cwd": "/project"});
    std::fs::write(&file, format!("{header}\n{prompt}\n{reply}\n")).unwrap();
    let pi = crate::pi_hosted::rpc::tests::FakePi::start();
    let launch = "reply-order-launch";
    let _attach = open_tests::host(&f).host_pi(launch, file.clone(), pi.rpc.clone());
    let (_, opened) = f
        .endpoint
        .exchange(
            &boot,
            shim_v4::PI_OPEN,
            json!({"protocol_version": 4, "request_id": uuid::Uuid::new_v4(),
                "session_id": SESSION, "session_file": file, "cwd": "/project",
                "pi_version": "1.5.0", "launch": launch,
                "model": {"provider": "test", "id": "pi-model", "context_window": 1000,
                    "max_output_tokens": 200}}),
        )
        .await;
    assert_ne!(opened["accepted"], false, "{opened}");
    let key = cortexkit_role_llm_runner::session_ref(&cortexkit_role_llm_runner::SessionIdentity {
        runner: "thalamus-pi",
        harness: "pi",
        session: SESSION,
    });
    let runner = open_tests::runner(&f);
    let core = open_tests::head_binding(SESSION, "prefrontal-core");
    let plan = open_tests::head_plan(false, false, false);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    open_tests::call_as(
        &runner,
        &core,
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.adopt refused: {refusal:?}"));
    let mut live = runner.subscribe(&core, &json!({})).await.unwrap();
    let lineage = runner.session(&key).unwrap().unwrap().lineage;
    let batch = |message: &Value| Batch {
        lineage: lineage.clone(),
        base: None,
        steps: vec![],
        refusal: None,
        resync: None,
        messages: vec![handed(message)],
    };
    runner.batch(&key, batch(&prompt)).await.unwrap();

    // The reply's lifecycle arrives first, as the extension sends it ...
    let control =
        |kind: &str| json!({"kind": "control", "event": {"type": kind, "mid": "entry-reply"}});
    runner
        .events(
            &key,
            EventBatch {
                batch: vec![control("message_started"), control("message_finished")],
                gap: false,
            },
        )
        .await
        .unwrap();
    let frames = runner.poll(&mut live).unwrap();
    let finished = frames
        .iter()
        .find(|frame| {
            frame["event"]["type"] == "message_finished" && frame["event"]["mid"] == "entry-reply"
        })
        .unwrap_or_else(|| panic!("the reply's finish didn't go out: {frames:?}"));
    assert!(finished["ordinal"].is_null(), "{finished}");
    let read = json!({"from_mid": "entry-reply", "limit": 1});
    let refused = open_tests::call_as(&runner, &core, "session.history", read.clone())
        .await
        .expect_err("the reply's row read before its entry arrived");
    assert_eq!(refused.code, "unknown_mid", "{refused:?}");

    // ... and the entry that stores it after.
    runner.batch(&key, batch(&reply)).await.unwrap();
    let page = open_tests::call_as(&runner, &core, "session.history", read)
        .await
        .unwrap_or_else(|refusal| panic!("the reply's row is unreadable: {refusal:?}"));
    assert_eq!(page["messages"][0]["mid"], "entry-reply", "{page}");
    let later = runner.poll(&mut live).unwrap();
    assert!(
        later
            .iter()
            .all(|frame| frame["event"]["mid"] != "entry-reply" || frame["ordinal"].is_null()),
        "a later frame gave the reply's ordinal: {later:?}"
    );
}
