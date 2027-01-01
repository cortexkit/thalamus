use super::*;
use crate::runner::{host, model_change_costs::tests::Rig};
use serde_json::json;

const MODEL: &str = "claude-opus-5-5";

async fn size(rig: &Rig, run: &str, model: &str) -> RequestSize {
    let runner = &rig.f.runner;
    let started = runner
        .store
        .snapshot(&rig.reference, |tx| tx.run_summary::<RunMeta>(&rig.run))
        .unwrap()
        .unwrap();
    let of = (run, started.send_id.as_str());
    let size = runner.request_size(&rig.reference, of, "anthropic", model);
    size.await.unwrap()
}

async fn touch(rig: &Rig, sequence: u64, at: u64) {
    let report = json!({"op": "report", "sequence": sequence, "report":
        {"kind": "cache_touch", "at": at, "ttl_ms": 1_000, "source": "response"}});
    rig.f.runner.route_account(&rig.reference, &report).await;
}

#[tokio::test]
async fn a_chat_without_an_answer_is_as_large_as_its_plan_and_the_message() {
    let rig = Rig::start(host::OPENCODE2).await;
    let of = |tokens| RequestSize {
        tokens,
        cached: Some(0),
    };
    // The message has five bytes, and the plan has no text yet.
    assert_eq!(size(&rig, &rig.run, MODEL).await, of(1));
    let mut session = rig.session();
    let bootstrap = session.launch.bootstrap.make_mut();
    let system = bootstrap.system.get_or_insert_default();
    system.push_str(&"word".repeat(1_000));
    let store = &rig.f.runner.store;
    let now = rig.f.runner.now();
    store
        .write(&rig.reference, |tx| tx.put_session(&session, now))
        .unwrap();
    assert_eq!(size(&rig, &rig.run, MODEL).await, of(1_001));
}

#[tokio::test]
async fn a_later_request_is_as_large_as_the_last_measured_one_and_the_new_message() {
    let rig = Rig::start(host::OPENCODE2).await;
    rig.append_opencode("finished", Some(&rig.run));
    let of = |tokens, cached| RequestSize { tokens, cached };
    // The run's own measured request had its message already.
    assert_eq!(size(&rig, &rig.run, MODEL).await, of(22, None));
    assert_eq!(size(&rig, "next-run", MODEL).await, of(23, None));
    assert_eq!(size(&rig, "next-run", "other-model").await, of(23, Some(0)));
}

#[tokio::test]
async fn the_cache_counts_only_until_it_expires() {
    let rig = Rig::start(host::OPENCODE2).await;
    rig.append_opencode("finished", Some(&rig.run));
    let now = rig.f.runner.now();
    touch(&rig, 1, now - 1_001).await;
    assert_eq!(size(&rig, "next-run", MODEL).await.cached, Some(0));
    touch(&rig, 2, now).await;
    assert_eq!(size(&rig, "next-run", MODEL).await.cached, Some(22));
}

/// 0.1.8 kept a waiting message's words and not their size.
#[tokio::test]
async fn a_message_that_an_older_version_took_in_has_its_size() {
    let rig = Rig::start(host::OPENCODE2).await;
    let store = &rig.f.runner.store;
    let started = store
        .snapshot(&rig.reference, |tx| tx.run_summary::<RunMeta>(&rig.run))
        .unwrap()
        .unwrap();
    store
        .write(&rig.reference, |tx| {
            let mut send: serde_json::Value = tx.send(&started.send_id)?.unwrap();
            send.as_object_mut().unwrap().remove("prompt_bytes");
            send["prompt"] = "word".repeat(500).into();
            tx.put_send(&started.send_id, &send)
        })
        .unwrap();
    assert_eq!(size(&rig, &rig.run, MODEL).await.tokens, 500);
}
