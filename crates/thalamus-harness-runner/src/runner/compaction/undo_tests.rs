//! An undo cut from the end of a session's history line in place
//! (`Runner::undo_in_place`), as a request's compaction step sees it. The entries kept
//! between requests belong to one history version, so the step maps its window again; it
//! then builds the request it would build afresh, from the entries that survive.

use super::rig::{mid, surface, Rig, Shape};
use crate::runner::{Undo, UndoWitness};

/// The host's answers to an undo's checks: the ids it lists, oldest first.
struct Listed {
    ids: Vec<String>,
    survivor: Option<String>,
}

#[async_trait::async_trait]
impl UndoWitness for Listed {
    async fn holds(&self, mid: &str) -> Result<bool, String> {
        Ok(self.ids.iter().any(|id| id == mid))
    }
    async fn listed_older(&self) -> Result<(Vec<String>, bool), String> {
        let at = self
            .survivor
            .as_ref()
            .and_then(|survivor| self.ids.iter().position(|id| id == survivor))
            .unwrap_or(0);
        let older: Vec<String> = self.ids[..at].iter().rev().take(100).cloned().collect();
        let complete = older.len() == at;
        Ok((older, complete))
    }
}

/// Remove the host's newest `n` rows, as a person's undo does, and cut them from the end
/// of the runner's history line.
pub(in crate::runner) async fn undo(rig: &Rig, n: usize) {
    let ids: Vec<String> = {
        let mut rows = rig.host.rows.lock().unwrap();
        let keep = rows.len() - n;
        rows.truncate(keep);
        rows.iter()
            .map(|row| row["id"].as_str().unwrap().to_owned())
            .collect()
    };
    let survivor = ids
        .iter()
        .rev()
        .find(|id| rig.runner.message_stored(&rig.key, id).unwrap())
        .cloned();
    let witness = Listed {
        ids,
        survivor: survivor.clone(),
    };
    assert_eq!(
        rig.runner
            .undo_in_place(&rig.key, survivor.as_deref(), &witness)
            .await
            .unwrap(),
        Undo::Cut
    );
}

/// The entries the session's next request renders, each as its bytes.
async fn entries(rig: &Rig) -> Vec<String> {
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    rig.runner
        .compaction_entries(&rig.key, &session)
        .await
        .unwrap()
        .0
        .iter()
        .map(|entry| serde_json::to_string(entry).unwrap())
        .collect()
}

/// Two sessions through the same history, one keeping its entries between requests and
/// one building each request afresh, with the runner indexing the host's messages.
async fn pair(kept: usize) -> (Rig, Rig, String, String) {
    let shape = Shape::Opencode2;
    let (system, tools) = surface();
    let mut rigs = Vec::new();
    for afresh in [false, true] {
        let mut rig = Rig::new(shape, shape.turns(0, 6, 3, 1_000)).await;
        if afresh {
            rig.compaction().sessions.build_afresh();
        }
        rig.index();
        rig.step(&system, &tools).await;
        rig.hand_over(kept).await;
        rig.step(&system, &tools).await;
        rig.step(&system, &tools).await;
        rigs.push(rig);
    }
    let afresh = rigs.pop().unwrap();
    (rigs.pop().unwrap(), afresh, system, tools)
}

/// An undo inside the window: the surviving entries read as they did, byte for byte,
/// the step maps its window again instead of reusing entries kept under the old history
/// version, and the request it builds is the one built afresh.
#[tokio::test]
async fn after_an_undo_in_place_the_step_maps_again_and_builds_the_fresh_request() {
    let (mut kept, mut afresh, system, tools) = pair(12).await;
    let before = entries(&kept).await;
    let version = kept
        .runner
        .session(&kept.key)
        .unwrap()
        .unwrap()
        .history_version;
    undo(&kept, 4).await;
    undo(&afresh, 4).await;
    let session = kept.runner.session(&kept.key).unwrap().unwrap();
    assert_eq!(session.history_version, version + 1);
    let mapped = kept.compaction().sessions.mapped().maps();
    let (a, b) = (
        kept.step(&system, &tools).await,
        afresh.step(&system, &tools).await,
    );
    let mapped = kept.compaction().sessions.mapped().maps() - mapped;
    assert!(
        mapped > 0,
        "entries kept under the old history version were reused"
    );
    assert_eq!(
        serde_json::to_string(&a.plan).unwrap(),
        serde_json::to_string(&b.plan).unwrap()
    );
    assert_eq!(a, b);
    let after = entries(&kept).await;
    assert_eq!(after[..], before[..before.len() - 4]);
    assert_eq!(after, entries(&afresh).await);
}

/// An undo that removes the message the applied view's cut names: the step still builds
/// a request, the one built afresh, from the entries that survive, and none of them is
/// a removed message.
#[tokio::test]
async fn the_view_still_renders_after_an_undo_removes_the_message_its_cut_names() {
    let (mut kept, mut afresh, system, tools) = pair(2).await;
    let rows = kept.host.rows.lock().unwrap().len();
    let through = mid(rows - 3);
    undo(&kept, 4).await;
    undo(&afresh, 4).await;
    assert!(!kept.runner.message_stored(&kept.key, &through).unwrap());
    let (a, b) = (
        kept.step(&system, &tools).await,
        afresh.step(&system, &tools).await,
    );
    assert_eq!(
        serde_json::to_string(&a.plan).unwrap(),
        serde_json::to_string(&b.plan).unwrap()
    );
    let after = entries(&kept).await;
    assert!(!after.is_empty());
    for (n, removed) in (rows - 4..rows).map(|n| (n, mid(n))) {
        assert!(
            after.iter().all(|entry| !entry.contains(&removed)),
            "row {n} was removed"
        );
    }
    eprintln!(
        "after the undo the plan applies view {:?}, managed {}, over {} entries",
        a.view_version,
        a.managed,
        after.len()
    );
}
