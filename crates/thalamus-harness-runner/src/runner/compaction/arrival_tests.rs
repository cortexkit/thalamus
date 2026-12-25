//! The compaction state of a chat that comes from another computer.
use super::rig::{surface, Rig, Shape};

const VIEWS: &str = "SELECT views FROM runner_compaction_session WHERE session_ref=?1";
const BRING: &str = "UPDATE runner_compaction_session SET views=?2 WHERE session_ref=?1";

/// The views as the store holds them, which is how a move brings them.
fn stored(rig: &Rig) -> String {
    rig.runner
        .store
        .read(&rig.key, |tx| {
            tx.tx.query_row(VIEWS, [&rig.key], |row| row.get(0))
        })
        .unwrap()
}

/// Put another copy's `views` into the store, past the state kept in memory.
fn bring(rig: &Rig, views: &str) {
    let write = |tx: &mut crate::runner::store::Tx<'_>| tx.tx.execute(BRING, [&rig.key, views]);
    assert_eq!(rig.runner.store.write(&rig.key, write).unwrap(), 1);
}

/// The version of the applied view that the next request would render.
fn applied(rig: &Rig) -> Option<u64> {
    let state = rig.compaction().sessions.store.load(&rig.key).unwrap();
    state.views.applied.as_ref().map(|view| view.version)
}

/// A chat leaves, works on another computer and comes back while this module still runs. The
/// module remembers the view of the copy that stayed here. The chat goes on with the view that
/// it brings, or its next request has every message in full.
#[tokio::test]
async fn a_chat_that_comes_back_goes_on_with_the_view_it_brings() {
    let mut rig = Rig::new(Shape::ClaudeCode, Shape::ClaudeCode.turns(0, 8, 1, 1_000)).await;
    let (system, tools) = surface();
    rig.set_up(&system, &tools).await;
    rig.hand_over(8).await;
    rig.step(&system, &tools).await;
    let (left_with, left) = (stored(&rig), applied(&rig));
    rig.hand_over(4).await;
    rig.step(&system, &tools).await;
    let (brought, newer) = (stored(&rig), applied(&rig));
    assert!(newer > left, "{newer:?} {left:?}");

    // Activation: the records of the copy that stayed here are gone or replaced.
    bring(&rig, &left_with);
    rig.runner.finish_return(&rig.key, true);
    assert_eq!(applied(&rig), left);
    // The first start of the chat puts in what it brought. The state was asked for before.
    rig.runner
        .commit_arrival(&rig.key, || bring(&rig, &brought));
    assert_eq!(applied(&rig), newer);
    assert_eq!(stored(&rig), brought);
}
