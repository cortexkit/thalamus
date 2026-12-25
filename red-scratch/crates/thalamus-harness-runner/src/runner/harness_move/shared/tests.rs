use super::*;
use crate::runner::compaction::rig::{mid, surface, Rig, Shape};
use cortexkit_role_compaction::view::{Edit, EditOp};

async fn history(keep: Option<usize>) -> Rig {
    let shape = Shape::Opencode2;
    // The setup session still owns a live run. Use its idle sibling.
    let mut rig = Rig::new(shape, shape.turns(0, 40, 1, 1000))
        .await
        .sibling("source");
    rig.rewrite(|s| s.launch.agent = Some("synthetic-agent".into()));
    // The first extra row is in history only, not in the model's numbering.
    rig.index_with_host_digests(&[(0, "runner")]);
    let (system, tools) = surface();
    rig.set_up(&system, &tools).await;
    if let Some(keep) = keep {
        rig.hand_over(keep).await;
        rig.step(&system, &tools).await;
    }
    rig
}

fn hold(rig: &Rig) {
    let s = rig.runner.session(&rig.key).unwrap().unwrap();
    let refs = super::super::source_refs(&rig.key, &s.harness).unwrap();
    rig.runner
        .store
        .write(&rig.key, |tx| {
            state::hold(tx.tx, "synthetic-hold", &refs, &rig.key)
        })
        .unwrap();
}

#[tokio::test]
async fn shared_tail_uses_the_cut_id_not_the_compaction_ordinal() {
    let rig = history(Some(18)).await;
    assert!(rig.runner.active_tail(&rig.key).is_err());
    hold(&rig);
    let take = crate::runner::store::entries::take_visits;
    take();
    let mut cursor = rig.runner.active_tail(&rig.key).unwrap();
    let cut = cursor.cut().unwrap();
    assert_eq!(cut.through, mid(rig.next() - 19));
    assert_ne!(cursor.snapshot.first_active, cut.ordinal + 1);
    assert!(cursor.verify_complete(&rig.runner).is_err());
    let mut ids = Vec::new();
    while let Some(rows) = cursor.next_page(&rig.runner).await.unwrap() {
        assert!(rows.len() <= SOURCE_PAGE);
        for row in rows {
            assert!(!row.raw.is_empty());
            ids.push(row.mid);
        }
    }
    assert_eq!(
        ids,
        (rig.next() - 18..rig.next()).map(mid).collect::<Vec<_>>()
    );
    assert_eq!(cursor.newest(), Some(ids.last().unwrap().as_str()));
    let visits = take();
    assert_eq!(visits.body_rows, 18, "only the 18 active rows are fetched");
    assert_eq!(visits.rebuild_rows, 0);
    assert_eq!(visits.written_rows, 0);
}

#[tokio::test]
async fn shared_tail_refuses_a_gap_in_the_final_page() {
    let rig = history(Some(18)).await;
    hold(&rig);
    let mut cursor = rig.runner.active_tail(&rig.key).unwrap();
    let first = cursor.next_page(&rig.runner).await.unwrap().unwrap();
    assert_eq!(first.len(), SOURCE_PAGE);
    rig.runner.store.write(&rig.key, |tx| {
        assert_eq!(tx.tx.execute("DELETE FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND ordinal=?3",
            rusqlite::params![rig.key, cursor.snapshot.lineage, i64::try_from(cursor.next).unwrap()])?, 1);
        Ok(())
    }).unwrap();
    assert!(cursor.next_page(&rig.runner).await.is_err());
    assert!(cursor.verify_complete(&rig.runner).is_err());
}

#[tokio::test]
async fn shared_tail_without_a_cut_does_not_skip_the_first_message() {
    let mut rig = history(None).await;
    hold(&rig);
    // Setup can be ready before the provider has handed over any view. An
    // unconfirmed view is not the same as a confirmed view without a cut.
    assert!(rig.runner.active_tail(&rig.key).is_err());
    let mut stored = rig.stored();
    Arc::make_mut(&mut stored.views).applied = Some(View::seal(8, vec![]));
    rig.compaction()
        .sessions
        .store_for_test()
        .put(&rig.key, &stored)
        .unwrap();
    rig.restart();
    let mut cursor = rig.runner.active_tail(&rig.key).unwrap();
    assert!(cursor.cut().is_none());
    assert_eq!(
        cursor.next_page(&rig.runner).await.unwrap().unwrap()[0].mid,
        mid(0)
    );
}

#[tokio::test]
async fn shared_tail_rejects_a_changed_view_even_if_no_message_changed() {
    let mut rig = history(Some(4)).await;
    hold(&rig);
    let mut cursor = rig.runner.active_tail(&rig.key).unwrap();
    assert_eq!(
        cursor.next_page(&rig.runner).await.unwrap().unwrap().len(),
        4
    );
    let mut stored = rig.stored();
    let current = Arc::make_mut(&mut stored.views);
    let cut = current.base.as_ref().unwrap().through.clone();
    current.applied = Some(View::seal(
        8,
        vec![Edit::new(8, EditOp::Cut { through: cut })],
    ));
    rig.compaction()
        .sessions
        .store_for_test()
        .put(&rig.key, &stored)
        .unwrap();
    rig.restart();
    assert_ne!(
        cursor.view(),
        rig.runner.active_tail(&rig.key).unwrap().view()
    );
    assert!(cursor.verify_complete(&rig.runner).is_err());
}
