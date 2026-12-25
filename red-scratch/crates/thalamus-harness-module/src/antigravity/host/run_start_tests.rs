//! Which runs a waiting change goes on the agent with, on the shared stand-in host: what the
//! host is told before each run's prompt. The real agent's part is in `tests_real`.
use super::*;
use crate::runner::plan_notes::{RequestMark, RequestSelection};
use crate::runner::stand_in::{fixture_for, owner, Fixture};
use crate::runner::tests::{send, worker_plan};
use crate::runner::{host::ANTIGRAVITY, Binding};
use cortexkit_role_compaction::setup::ModelRef;
use cortexkit_role_tool_provider::catalog::ToolVersion;
use serde_json::json;
use std::sync::atomic::Ordering;

const DEFERRED: [&str; 4] = [
    "on_prefix_rebuild",
    "on_system_rebuild",
    "on_history_rebuild",
    "notes_until_rebuild",
];

struct Chat {
    f: Fixture,
    binding: Binding,
    reference: String,
}

fn model(name: &str, variant: Option<&str>) -> RunModel {
    RunModel {
        provider: "google".into(),
        model: name.into(),
        variant: variant.map(str::to_owned),
    }
}

impl Chat {
    /// A chat that sent its first request to model `one`. The stand-in stores no steps of
    /// Antigravity's agent, so the runner never sees that run end. The host's question
    /// doesn't depend on it.
    async fn new() -> Self {
        let f = fixture_for(ANTIGRAVITY);
        f.host.in_place.store(true, Ordering::SeqCst);
        f.provider
            .tool_versions
            .lock()
            .unwrap()
            .insert(("aft".into(), "bash".into()), ToolVersion::new(2, 1, 0));
        let mut binding = owner();
        binding.identity = subc_protocol::BindIdentity::new(ANTIGRAVITY, "s1");
        binding.set_folder("/tmp/project");
        let reference = binding.session_ref().unwrap();
        let mut first = send("hello", "first");
        first["plan"] = worker_plan();
        f.call(&binding, "session.send", first).await.unwrap();
        f.handover_finished(&reference).await;
        f.observe(&reference).await;
        let chat = Self {
            f,
            binding,
            reference,
        };
        assert!(chat.starts_on(&model("one", None)).await["install"].is_null());
        chat
    }

    /// What a run about to start on `model` is told to use.
    async fn starts_on(&self, model: &RunModel) -> Value {
        surface(&self.f.runner, &self.reference, model)
            .await
            .unwrap()
    }

    /// A change of the system text, accepted under `policy`.
    async fn change(&self, policy: &str) {
        self.f
            .provider
            .texts
            .lock()
            .unwrap()
            .insert("prefrontal-core".into(), "Changed text.".into());
        let mut plan = worker_plan();
        plan["system_text_items"][0]["params"]["role"] = json!("reviewer");
        let mut change = json!({"plan": plan, "policy": policy, "generation": 1});
        if policy == "notes_until_rebuild" {
            change["system_note"] = json!("You review now.");
        }
        let reply = self
            .f
            .call(&self.binding, "session.refresh", change)
            .await
            .unwrap();
        assert_eq!(reply["applies_from_next_run"], false, "{reply}");
    }

    fn edit(&self, edit: impl FnOnce(&mut crate::runner::SessionRecord)) {
        let mut session = self.f.runner.session(&self.reference).unwrap().unwrap();
        edit(&mut session);
        self.f
            .runner
            .store
            .write(&self.reference, |tx| {
                tx.put_session(&session, self.f.runner.now())
            })
            .unwrap();
    }
}

/// Under every rung a change waits through any number of runs on the same model, however
/// long that takes, and what each of them is told to use stays the same byte for byte. The
/// first run on another model gets it.
#[tokio::test]
async fn a_change_waits_for_the_run_that_changes_the_model() {
    for policy in DEFERRED {
        let chat = Chat::new().await;
        let before = chat.starts_on(&model("one", None)).await.to_string();
        chat.change(policy).await;
        for _ in 0..3 {
            chat.f
                .clock
                .fetch_add(24 * 60 * 60 * 1000, Ordering::SeqCst);
            let used = chat.starts_on(&model("one", None)).await.to_string();
            assert_eq!(used, before, "{policy}");
        }
        let offered = chat.starts_on(&model("two", None)).await;
        assert_eq!(offered["install"], true, "{policy}: {offered}");
        assert_eq!(offered["generation"], 1, "{policy}");
        assert!(
            offered["system_text"]
                .as_str()
                .unwrap()
                .contains("Changed text."),
            "{policy}: {offered}"
        );
    }
}

/// `session.flush_prefix` and a cache whose reported lifetime has passed each let the next
/// run take the change; a cache within its lifetime doesn't.
#[tokio::test]
async fn a_flush_and_a_lapsed_cache_let_the_next_run_take_the_change() {
    let chat = Chat::new().await;
    chat.change("on_prefix_rebuild").await;
    chat.f
        .call(
            &chat.binding,
            "session.flush_prefix",
            json!({"send_id": "flush"}),
        )
        .await
        .unwrap();
    let offered = chat.starts_on(&model("one", None)).await;
    assert_eq!(offered["install"], true, "{offered}");

    let chat = Chat::new().await;
    chat.change("on_prefix_rebuild").await;
    let now = chat.f.runner.now();
    assert!(chat.f.runner.take_cache_report(
        &chat.reference,
        &json!({"kind": "cache_touch", "at": now, "ttl_ms": 300_000, "source": "response"})
    ));
    chat.f.clock.fetch_add(299_000, Ordering::SeqCst);
    let kept = chat.starts_on(&model("one", None)).await;
    assert!(kept["install"].is_null(), "{kept}");
    chat.f.clock.fetch_add(2_000, Ordering::SeqCst);
    let offered = chat.starts_on(&model("one", None)).await;
    assert_eq!(offered["install"], true, "{offered}");
}

/// Another effort lets the next run take the change only when the model's catalog facts say
/// that it loses the cache, or say nothing.
#[tokio::test]
async fn an_effort_change_counts_as_the_models_facts_say() {
    for (keeps_cache, waits) in [(None, false), (Some(false), false), (Some(true), true)] {
        let chat = Chat::new().await;
        chat.change("on_prefix_rebuild").await;
        let effort = |level: &str| {
            let mut model = ModelRef::new("google", "one");
            model.variant = Some(level.into());
            model
        };
        chat.edit(|session| {
            session.change.last_request = Some(RequestMark {
                route: Some("google/one".into()),
                selection: Some(RequestSelection {
                    model: effort("low"),
                    thinking: None,
                }),
                ..Default::default()
            });
        });
        chat.f
            .runner
            .store
            .write(&chat.reference, |tx| {
                let mut run: crate::runner::RunRecord = tx.live_runs()?.pop().unwrap();
                run.model = Some(model("one", Some("high")));
                run.effort_change_cache = keeps_cache;
                tx.put_run(&run.run_id.clone(), &run)
            })
            .unwrap();
        let used = chat.starts_on(&model("one", Some("high"))).await;
        assert_eq!(used["install"].is_null(), waits, "{keeps_cache:?}: {used}");
    }
}

/// A compatible new version of a tool comes with the first run that reaches a point, also
/// with no change waiting, and not before.
#[tokio::test]
async fn a_new_tool_version_comes_with_the_run_that_reaches_a_point() {
    let chat = Chat::new().await;
    let bash = |surface: &Value| {
        surface["tools"]
            .as_array()
            .unwrap()
            .iter()
            .find(|tool| tool["name"] == "bash")
            .unwrap()["version"]
            .clone()
    };
    let key = ("aft".to_owned(), "bash".to_owned());
    chat.f
        .provider
        .tool_versions
        .lock()
        .unwrap()
        .insert(key, ToolVersion::new(2, 2, 0));
    chat.f
        .provider
        .catalog_salt
        .lock()
        .unwrap()
        .insert("aft".into(), "-new".into());
    chat.f
        .runner
        .warm_tool_catalogs_after_probe_interval_for_test(&chat.reference)
        .await;
    let kept = chat.starts_on(&model("one", None)).await;
    assert!(kept["install"].is_null(), "{kept}");
    assert_eq!(bash(&kept), "2.1.0");
    let offered = chat.starts_on(&model("two", None)).await;
    assert_eq!(offered["install"], true, "{offered}");
    assert_eq!(offered["generation"], kept["generation"], "{offered}");
    assert_eq!(bash(&offered), "2.2.0");
}
