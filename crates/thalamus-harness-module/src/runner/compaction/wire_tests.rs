//! What a session's compaction provider reads from the runner about the session and its
//! own views: the harness Setup names for the sessions the provider creates for the
//! session's work (`child_harness`, W5.1) with the rules it names beside it, and the module
//! `session.applied_view` names as having handed over the view it answers (`applied_by`,
//! W5.6).

use serde_json::{json, Value};

use super::rig::{surface, Rig, Shape};

/// The Setup the session's first step sent.
async fn first_setup(shape: Shape) -> Value {
    let (system, tools) = surface();
    let mut rig = Rig::new(shape, shape.turns(0, 2, 1, 1_000)).await;
    // The rig keeps no log of the provider's calls unless asked.
    rig.mc
        .unrecorded
        .store(false, std::sync::atomic::Ordering::Relaxed);
    rig.step(&system, &tools).await;
    let setups = rig.mc.calls_to("compaction.setup");
    assert_eq!(setups.len(), 1, "{setups:?}");
    setups[0]["params"].clone()
}

/// A Pi session's Setup names OpenCode 2 for its provider's child sessions, such as
/// summarizers: Pi's host runs only the sessions a Pi process attaches, so it can't create
/// one, and this module hosts OpenCode 2 beside it.
#[tokio::test]
async fn a_pi_sessions_setup_names_opencode2_for_its_providers_children() {
    let setup = first_setup(Shape::Pi).await;
    assert_eq!(setup["child_harness"], "opencode2", "{setup}");
}

/// An OpenCode 2 session's Setup names no harness for its provider's children: its own
/// host creates them, and an absent `child_harness` means the session's own harness.
#[tokio::test]
async fn an_opencode2_sessions_setup_names_no_child_harness() {
    let setup = first_setup(Shape::Opencode2).await;
    assert!(setup.get("child_harness").is_none(), "{setup}");
}

/// A Claude Code session's Setup names OpenCode 2 for its provider's child sessions: a
/// Claude Code session runs with the plan's tools inside Claude Code's own launch, no
/// clean one-shot session without tools such as a summarizer needs. On a Claude 5 model
/// its rules bind signed parts to their history and price an edit by the suffix it
/// rewrites, as on OpenCode 2, and it takes anchored views: the gateway renders the parts
/// a `new_signed: "strip"` view leaves out of the plan as dropped.
#[tokio::test]
async fn a_claude_code_sessions_setup_names_opencode2_for_its_providers_children() {
    let setup = first_setup(Shape::ClaudeCode).await;
    assert_eq!(setup["child_harness"], "opencode2", "{setup}");
    assert_eq!(
        setup["rules"],
        json!({"signed_parts": "bound", "history_edit_cost": "suffix"}),
        "{setup}"
    );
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
