//! What a session's compaction provider reads from the runner about the session and its
//! own views: the harness Setup names for the sessions the provider creates for the
//! session's work (`child_harness`) with the rules it names beside it, and the module
//! `session.applied_view` names as having handed over the view it answers (`applied_by`).

use serde_json::{json, Value};

use super::rig::{surface, Rig, Shape};

/// The Setup the session's first step sent.
async fn first_setup(shape: Shape, hosted: &[Shape]) -> Value {
    let body = first_setup_body(shape, hosted, false).await;
    serde_json::from_slice::<Value>(&body).unwrap()["params"].clone()
}

async fn first_setup_body(shape: Shape, hosted: &[Shape], pi_starts: bool) -> Vec<u8> {
    let (system, tools) = surface();
    let mut rig =
        Rig::with_hosts_and_pi_starts(shape, shape.turns(0, 2, 1, 1_000), hosted, pi_starts).await;
    // The rig keeps no log of the provider's calls unless asked.
    rig.mc
        .unrecorded
        .store(false, std::sync::atomic::Ordering::Relaxed);
    rig.step(&system, &tools).await;
    let mut setups = rig.mc.setup_bodies.lock().unwrap();
    assert_eq!(setups.len(), 1, "{setups:?}");
    setups.pop().unwrap()
}

#[tokio::test]
async fn pi_starting_sessions_does_not_change_setup_with_opencode2() {
    let hosts = [Shape::Pi, Shape::ClaudeCode, Shape::Opencode2];
    // Captured before Pi could start sessions. Check the actual outgoing bytes, not
    // the value after parsing and reserializing it.
    let pinned = concat!(
        r#"{"method":"compaction.setup","params":{"preset":"head","child_harness":"opencode2","model":{"provider":"anthropic","model":"claude-opus-5"},"view_anchor":true,"#,
        r#""limits":{"page":{"max_entries":512,"max_bytes":1048576}},"context_window":1000000,"output_reserve":32000,"#,
        r#""rules":{"signed_parts":"none","history_edit_cost":"suffix"},"detects":["model_change","effort_change","surface_change","over_limit"],"#,
        r#""newest":{"ordinal":6,"mid":"msg_00000005","digest":"4da7716e04117af964049e583e4fa86ae872c38bfb148feca1d39a2b5180a363"},"now":1000000}}"#,
    );
    let body = first_setup_body(Shape::Pi, &hosts, true).await;
    assert_eq!(std::str::from_utf8(&body).unwrap(), pinned);
}

#[tokio::test]
async fn pi_starting_sessions_falls_back_to_itself_only_when_no_other_host_can_start() {
    for (hosted, expected) in [
        (&[Shape::Pi, Shape::ClaudeCode][..], "claude-code"),
        (&[Shape::Pi][..], "pi"),
    ] {
        let body = first_setup_body(Shape::Pi, hosted, true).await;
        let setup: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(setup["params"]["child_harness"], expected, "{setup}");
    }
}

/// A Pi session's Setup names OpenCode 2 for its provider's child sessions, such as
/// summarizers: Pi's host runs only the sessions a Pi process attaches, so it can't create
/// one, and this module hosts OpenCode 2 beside it.
#[tokio::test]
async fn a_pi_sessions_setup_names_opencode2_for_its_providers_children() {
    let setup = first_setup(Shape::Pi, &[Shape::Pi, Shape::ClaudeCode, Shape::Opencode2]).await;
    assert_eq!(setup["child_harness"], "opencode2", "{setup}");
}

/// Without OpenCode 2, a Pi session's children use another hosted host that can start
/// them from a send.
#[tokio::test]
async fn a_pi_sessions_setup_names_claude_code_when_no_opencode2_is_hosted() {
    let setup = first_setup(Shape::Pi, &[Shape::Pi, Shape::ClaudeCode]).await;
    assert_eq!(setup["child_harness"], "claude-code", "{setup}");
}

/// A Pi-only runner names no child harness when no hosted host can start a session.
#[tokio::test]
async fn a_pi_only_sessions_setup_names_no_child_harness() {
    let setup = first_setup(Shape::Pi, &[Shape::Pi]).await;
    assert!(setup.get("child_harness").is_none(), "{setup}");
}

#[tokio::test]
async fn pi_setup_declares_the_serving_models_catalog_rule() {
    use crate::runner::effort_catalog::{tests::Fusiform, Catalog};
    use std::sync::{atomic::Ordering, Arc};

    for (provider, id, fact, expected) in [
        ("openai", "gpt-6.2-sol", Some(true), "bound"),
        ("anthropic", "claude-opus-5", Some(false), "none"),
        ("anthropic", "claude-opus-5-5", Some(false), "none"),
        ("anthropic", "claude-opus-5-5", None, "bound"),
    ] {
        let shape = Shape::Pi;
        let mut rig = Rig::new(shape, shape.turns(0, 2, 1, 1_000)).await;
        let mut session = rig.runner.session(&rig.key).unwrap().unwrap();
        session.host_model = Some(crate::management::OpenModel {
            provider: provider.into(),
            id: id.into(),
        });
        rig.runner
            .store
            .write(&rig.key, |tx| tx.put_session(&session, 1_000_000))
            .unwrap();
        let fusiform = Arc::new(Fusiform::default());
        *fusiform.preserved_reasoning.lock().unwrap() = fact;
        rig.runner
            .set_effort_catalog(Catalog::new(fusiform.clone()));
        rig.mc.unrecorded.store(false, Ordering::Relaxed);
        let (system, tools) = surface();
        rig.step(&system, &tools).await;
        let setups = rig.mc.setup_bodies.lock().unwrap();
        let setup: Value = serde_json::from_slice(&setups[0]).unwrap();
        assert_eq!(setup["params"]["model"]["model"], id);
        assert_eq!(
            setup["params"]["rules"]["signed_parts"], expected,
            "{setup}"
        );
        let calls = fusiform.calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0]["arguments"]["provider_id"], provider);
        assert_eq!(calls[0]["arguments"]["model_id"], id);
    }
}

#[derive(Debug)]
struct SetupWarning {
    level: tracing::Level,
    target: String,
    fields: std::collections::BTreeMap<String, String>,
}

#[derive(Clone, Default)]
struct SetupWarnings(std::sync::Arc<std::sync::Mutex<Vec<SetupWarning>>>);

impl crate::test_tracing::Capture for SetupWarnings {
    fn event(&self, event: &tracing::Event<'_>) {
        struct Fields(std::collections::BTreeMap<String, String>);
        impl tracing::field::Visit for Fields {
            fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                self.0.insert(field.name().into(), value.into());
            }
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                self.0.insert(field.name().into(), format!("{value:?}"));
            }
        }
        let mut fields = Fields(Default::default());
        event.record(&mut fields);
        if fields.0.get("message").is_some_and(|message| {
            message.contains("no hosted harness can start a session from a send")
        }) {
            self.0.lock().unwrap().push(SetupWarning {
                level: *event.metadata().level(),
                target: event.metadata().target().into(),
                fields: fields.0,
            });
        }
    }
}

/// Only a Setup with no host able to start the provider's children warns. Reads of
/// the same session's facts must not repeat that warning.
#[tokio::test]
async fn setup_warns_once_when_no_host_can_start_its_providers_children() {
    let log = SetupWarnings::default();
    let _capture = crate::test_tracing::enter(log.clone());
    let count = || log.0.lock().unwrap().len();
    let mut reference = String::new();
    for (shape, hosted) in [
        (Shape::Pi, vec![Shape::Pi]),
        (Shape::Pi, vec![Shape::Pi, Shape::ClaudeCode]),
        (Shape::ClaudeCode, vec![Shape::ClaudeCode]),
        (Shape::Opencode2, vec![Shape::Opencode2]),
    ] {
        let rig = Rig::with_hosts(shape, shape.turns(0, 2, 1, 1_000), &hosted).await;
        rig.mc
            .unrecorded
            .store(false, std::sync::atomic::Ordering::Relaxed);
        let session = rig.runner.session(&rig.key).unwrap().unwrap();
        let before_facts = count();
        let facts = rig
            .runner
            .compaction_facts(&session)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(count(), before_facts, "facts warned for {hosted:?}");
        let route = rig.runner.compaction_route(&session, &facts).unwrap();
        let warnings_per_setup = usize::from(hosted == [Shape::Pi]);
        // Call Setup directly on this current-thread runtime so the observer sees it.
        for _ in 0..2 {
            let before_setup = count();
            rig.compaction()
                .sessions
                .setup(&rig.key, &facts, route.as_ref(), &[], rig.at_ms)
                .await
                .unwrap();
            assert_eq!(count(), before_setup + warnings_per_setup, "{hosted:?}");
            rig.runner.compaction_facts(&session).await.unwrap();
            assert_eq!(count(), before_setup + warnings_per_setup, "facts warned");
        }
        assert_eq!(rig.mc.calls_to("compaction.setup").len(), 2);
        if hosted == [Shape::Pi] {
            reference = rig.key.clone();
        }
    }
    let warnings = log.0.lock().unwrap();
    assert_eq!(warnings.len(), 2, "{warnings:?}");
    for warning in warnings.iter() {
        assert_eq!(warning.level, tracing::Level::WARN);
        assert_eq!(warning.target, "runner");
        assert_eq!(warning.fields["session"], reference);
        assert_eq!(warning.fields["harness"], "pi");
        assert_eq!(
            warning.fields["message"],
            "no hosted harness can start a session from a send, so the compaction provider's child sessions (summarizers) cannot start"
        );
    }
}

/// An OpenCode 2 session's Setup names no harness for its provider's children: its own
/// host creates them, and an absent `child_harness` means the session's own harness.
#[tokio::test]
async fn an_opencode2_sessions_setup_names_no_child_harness() {
    let setup = first_setup(Shape::Opencode2, &[Shape::Opencode2]).await;
    assert!(setup.get("child_harness").is_none(), "{setup}");
}

/// A Claude Code session's children stay on its own host, even when OpenCode 2 is hosted.
/// Setup also declares `view_anchor`, so the provider may name `built_through` and
/// `new_signed` in its views.
#[tokio::test]
async fn a_claude_code_sessions_setup_names_no_child_harness() {
    let setup = first_setup(Shape::ClaudeCode, &[Shape::ClaudeCode, Shape::Opencode2]).await;
    assert!(setup.get("child_harness").is_none(), "{setup}");
    assert_eq!(setup["view_anchor"], true, "{setup}");
}

/// `session.applied_view` names the module the daemon attested for the route whose
/// `session.apply_view` handed the view over, once the view applies at a step boundary;
/// before then it answers no view and no module.
async fn the_applied_view_names_the_module_that_handed_it_over(shape: Shape) {
    use cortexkit_role_compaction::read::Role;
    use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
    let (system, tools) = surface();
    let mut rig = Rig::new(shape, shape.turns(0, 2, 1, 1_000)).await;
    rig.step(&system, &tools).await;
    let applied = |rig: &Rig| {
        let runner = rig.runner.clone();
        let provider = rig.provider.clone();
        async move {
            runner
                .compaction_serve(
                    &provider,
                    cortexkit_role_compaction::ops::SESSION_APPLIED_VIEW,
                    json!({}),
                )
                .await
                .unwrap()
        }
    };
    let view = View::seal(
        1,
        vec![Edit::new(
            1,
            EditOp::Insert {
                at: InsertAt::Start,
                message: InsertedMessage::new("head", Role::User, vec!["summary".into()]),
            },
        )],
    );
    let answer = rig
        .runner
        .compaction_serve(
            &rig.provider,
            cortexkit_role_compaction::ops::SESSION_APPLY_VIEW,
            json!({"view": view}),
        )
        .await
        .unwrap();
    assert_eq!(answer["answer"], "accepted", "{answer}");
    assert_eq!(
        applied(&rig).await,
        json!({}),
        "the view applies at the next step"
    );
    rig.step(&system, &tools).await;
    assert_eq!(
        applied(&rig).await,
        json!({"view": view, "applied_by": "magic-context"})
    );
}

#[tokio::test]
async fn opencode2_the_applied_view_names_the_module_that_handed_it_over() {
    the_applied_view_names_the_module_that_handed_it_over(Shape::Opencode2).await;
}

#[tokio::test]
async fn pi_the_applied_view_names_the_module_that_handed_it_over() {
    the_applied_view_names_the_module_that_handed_it_over(Shape::Pi).await;
}
