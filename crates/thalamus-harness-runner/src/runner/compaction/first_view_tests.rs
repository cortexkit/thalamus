//! The provider's first view of a new chat, handed over while only the person's first message
//! is there and no model request went out: two messages in front of it, and no cut.

use std::sync::atomic::Ordering;

use cortexkit_compaction_view::render::PlanItem;
use cortexkit_role_compaction::ops::SESSION_APPLY_VIEW;
use cortexkit_role_compaction::read::Role;
use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
use serde_json::json;
use tokio::sync::oneshot;

use super::rig::{mid, Rig, Shape};
use crate::neutral::session::StepPlan;

const SHAPES: [Shape; 3] = [Shape::Opencode2, Shape::Pi, Shape::ClaudeCode];

async fn hand_over(rig: &Rig) {
    let insert = |id: &str, role, text: &str| {
        let message = InsertedMessage::new(id, role, vec![text.into()]);
        Edit::new(
            1,
            EditOp::Insert {
                at: InsertAt::Start,
                message,
            },
        )
    };
    let view = View::seal(
        1,
        vec![
            insert("memory", Role::User, "What we know."),
            insert("memory-answer", Role::Assistant, "Noted."),
        ],
    );
    let params = json!({ "view": view });
    let serve = rig
        .runner
        .compaction_serve(&rig.provider, SESSION_APPLY_VIEW, params);
    assert_eq!(serve.await.unwrap()["answer"], "accepted");
}

async fn step(rig: &Rig) -> StepPlan {
    let tools = json!([]);
    let step =
        rig.runner
            .compaction_step(&rig.key, "surface", Some(("system", &tools)), None, None);
    step.await.unwrap().unwrap()
}

/// What the request holds, in its order.
fn shown(step: &StepPlan) -> Vec<String> {
    let items = step.plan.items.iter();
    items
        .map(|item| match item {
            PlanItem::Insert { id, .. } => id.clone(),
            PlanItem::Entry { mid, .. } => mid.clone(),
        })
        .collect()
}

#[tokio::test(start_paused = true)]
async fn a_view_handed_over_while_setup_is_open_is_in_the_chats_first_request() {
    for shape in SHAPES {
        let rig = Rig::new(shape, shape.prompt(0, 1_000)).await;
        rig.mc.unrecorded.store(false, Ordering::Relaxed);
        let (entered, setup) = oneshot::channel();
        let (release, held) = oneshot::channel();
        *rig.mc.setup_gate.lock().unwrap() = Some((entered, held));
        let provider = async {
            setup.await.unwrap();
            hand_over(&rig).await;
            release.send(()).unwrap();
        };
        let (first, ()) = tokio::join!(step(&rig), provider);
        let with_memory = ["memory".to_owned(), "memory-answer".to_owned(), mid(0)];
        assert_eq!(shown(&first), with_memory);
        assert_eq!((first.view_version, first.cut.clone()), (Some(1), None));
        assert!(rig.mc.calls_to("compaction.ride").is_empty());

        // The next request of the same turn keeps those bytes, and asks for no other view.
        let second = step(&rig).await;
        assert_eq!(shown(&second), with_memory);
        assert!(second.history.is_none());
        let setups = rig.mc.calls_to("compaction.setup");
        assert_eq!(setups.len(), 1);
        assert_eq!(setups[0]["params"]["view_in_setup"], true, "{setups:?}");
    }
}

/// Handed over after the first request went out, it is in the next one.
#[tokio::test(start_paused = true)]
async fn a_view_handed_over_after_the_first_request_is_in_the_second() {
    for shape in SHAPES {
        let rig = Rig::new(shape, shape.prompt(0, 1_000)).await;
        assert_eq!(shown(&step(&rig).await), [mid(0)]);
        hand_over(&rig).await;
        let with_memory = ["memory".to_owned(), "memory-answer".to_owned(), mid(0)];
        assert_eq!(shown(&step(&rig).await), with_memory);
    }
}
