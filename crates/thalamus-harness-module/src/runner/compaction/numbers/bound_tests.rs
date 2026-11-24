//! The message-number check's memory follows the session's window.
use super::super::rig::{surface, Rig, Shape};
use std::collections::HashSet;

fn kept(rig: &Rig) -> usize {
    rig.runner
        .message_numbers
        .seen
        .lock()
        .unwrap()
        .get(&rig.key)
        .map_or(0, HashSet::len)
}

/// Once a cut moves older messages out of the window, the check keeps no hash of them:
/// its memory of a session grows with the window, not with every message the session
/// had since the module started. Before, a cut kept every hash, so after one the check
/// held at least as many as the whole history's (here 61 before the cut).
#[tokio::test]
async fn the_check_keeps_only_the_windows_messages_after_a_cut() {
    let shape = Shape::Opencode2;
    let (system, tools) = surface();
    let mut rig = Rig::new(shape, shape.turns(0, 20, 2, 1_000)).await;
    rig.index();
    rig.step(&system, &tools).await;
    rig.step(&system, &tools).await;
    let whole = kept(&rig);
    assert!(
        whole > 20,
        "the whole history's messages were checked: {whole}"
    );
    rig.hand_over(6).await;
    rig.step(&system, &tools).await;
    rig.step(&system, &tools).await;
    let window = kept(&rig);
    assert!(
        window <= 8,
        "hashes kept after a cut that keeps 6 rows: {window} (before the cut {whole})"
    );
}
