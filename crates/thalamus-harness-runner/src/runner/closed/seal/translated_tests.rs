use super::*;
use crate::neutral::views::{Moved, TranslatedSeed, WindowBase};
use crate::runner::compaction::rig::{mid, Rig, Shape};
use cortexkit_role_compaction::view::{Edit, EditOp, View};
use serde_json::json;
use std::sync::Arc;
use thalamus_harness_archive::Numbered;

// The old full translation counted the first 102 messages from one. The
// retained reply and every subsequent message used the real checkpoint.
fn install(rig: &Rig, checkpoint: u64, cut: usize) {
    let mut stored = rig.stored();
    let views = Arc::make_mut(&mut stored.views);
    views.moved = Some(Moved {
        through: mid(101),
        checkpoint,
    });
    views.translated_seed = Some(TranslatedSeed {
        cut: mid(101),
        tail_mid: mid(102),
        tail_ordinal: 103,
        numbers: Some((checkpoint + 1, checkpoint + 1)),
        tag_floor: checkpoint,
    });
    views.move_in_tag_floor = Some(checkpoint + 1);
    views.base = Some(WindowBase {
        through: mid(cut - 1),
        ordinal: cut as u64,
        checkpoint: checkpoint + (cut - 102) as u64,
    });
    views.applied = Some(View::seal(
        2,
        vec![Edit::new(
            2,
            EditOp::Cut {
                through: mid(cut - 1),
            },
        )],
    ));
    rig.compaction()
        .sessions
        .store_for_test()
        .put(&rig.key, &stored)
        .unwrap();
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    let numbers: Vec<_> = (0..110)
        .map(|i| {
            let tag = if i < 102 {
                i as u64 + 1
            } else {
                checkpoint + (i - 101) as u64
            };
            (mid(i), Some((tag, tag)))
        })
        .collect();
    rig.runner
        .store
        .write(&rig.key, |tx| {
            tx.seed_message_numbers(&session.lineage, &numbers, true)
        })
        .unwrap();
}

async fn translated() -> tests::Sealed {
    let rows = (0..110)
        .map(|at| {
            json!({
                "type":"user", "id":mid(at), "time":{"created":1000+at}, "text":"sample"
            })
        })
        .collect();
    let rig = Rig::new(Shape::Opencode2, rows).await;
    rig.index();
    rig.rewrite(|session| {
        session.owner.principal = subc_protocol::Principal::Reserved {
            module_id: "prefrontal".into(),
        };
        session.launch.agent = Some("agent-fixture".into());
    });
    let folder = tempfile::tempdir().unwrap();
    let vault = Arc::<tests::Vault>::default();
    rig.runner
        .set_closed_files(ClosedFiles::new(folder.path(), Arc::new(vault.clone())));
    tests::Sealed { rig, folder, vault }
}

/// A chat whose rows were copied here with its first program's data was numbered by position past
/// the checkpoint that came with it. Its new messages took the numbers above the checkpoint again.
#[tokio::test]
async fn a_number_given_twice_around_a_move_stays_with_the_later_message() {
    const CHECKPOINT: u64 = 97;
    let mut chat = translated().await;
    install(&chat.rig, CHECKPOINT, 108);
    let mut stored = chat.rig.stored();
    Arc::make_mut(&mut stored.views).translated_seed = None;
    let sessions = &chat.rig.compaction().sessions;
    sessions
        .store_for_test()
        .put(&chat.rig.key, &stored)
        .unwrap();
    let runner = &chat.rig.runner;
    let history = runner.closed_history(&chat.rig.key).await.unwrap();
    let page = async |first: u64, limit: usize| {
        let page = runner.closed_page(&history, first, limit, 1 << 20, None);
        page.await.unwrap().messages
    };
    let rows = page(1, 107).await;
    for (row, at) in rows.iter().zip(1..) {
        let number = match at {
            1..=CHECKPOINT => Some(at),
            98..=102 => None,
            _ => Some(at - 102 + CHECKPOINT),
        };
        assert_eq!(row.entry.parts[0].tag, number, "{at}");
        assert_eq!(row.entry.numbers_unknown, number.is_none(), "{at}");
    }
    for at in [1, 97, 98, 99, 102, 103, 104] {
        assert_eq!(page(at, 1).await[0], rows[at as usize - 1], "{at}");
    }
    chat.seal().await;
    let part = chat.part().reference.unwrap();
    assert_eq!(part.through.tag_checkpoint, CHECKPOINT + 5);
    let files = chat.rig.runner.closed_files().unwrap();
    let reader = files.reader(&part).await.unwrap();
    for (tag, ordinal) in [(1, 1), (97, 97), (98, 103), (102, 107)] {
        let found = reader.row_by_tag(tag).await.unwrap();
        assert!(
            matches!(&found, Numbered::Row(row) if row.closed.entry.ordinal == ordinal),
            "{tag}: {found:?}"
        );
    }
    drop(reader);
    chat.restart();
    chat.seal().await;
    assert_eq!(chat.part().reference, Some(part));
}

#[tokio::test]
async fn a_full_translation_keeps_its_real_numbers_across_seal_pages_and_restart() {
    for checkpoint in [100, 102, 105] {
        let mut chat = translated().await;
        install(&chat.rig, checkpoint, 108);
        let runner = &chat.rig.runner;
        let history = runner.closed_history(&chat.rig.key).await.unwrap();
        let rows = runner
            .closed_page(&history, 1, 107, 1 << 20, None)
            .await
            .unwrap()
            .messages;
        for (i, row) in rows.iter().enumerate() {
            let unknown = i < 102 && checkpoint != 102;
            assert_eq!(row.entry.numbers_unknown, unknown);
            let number = if i < 102 {
                i as u64 + 1
            } else {
                checkpoint + (i - 101) as u64
            };
            assert_eq!(row.entry.parts[0].tag, (!unknown).then_some(number));
        }
        for at in [1, 101, 102, 103, 104] {
            let page = runner
                .closed_page(&history, at, 1, 1 << 20, None)
                .await
                .unwrap();
            assert_eq!(page.messages[0], rows[at as usize - 1]);
        }
        chat.seal().await;
        let part = chat.part().reference.unwrap();
        assert_eq!(part.through.tag_checkpoint, checkpoint + 5);
        let reader = runner.closed_files().unwrap().reader(&part).await.unwrap();
        if checkpoint != 102 {
            assert!(matches!(
                reader.row_by_tag(1).await.unwrap(),
                Numbered::Unknown
            ));
        }
        assert!(
            matches!(reader.row_by_tag(checkpoint+1).await.unwrap(), Numbered::Row(row) if row.closed.entry.ordinal==103)
        );
        chat.restart();
        chat.seal().await;
        assert_eq!(chat.part().reference, Some(part));
    }
}

#[tokio::test]
async fn an_unused_positional_copy_is_rebuilt_before_any_switch() {
    let chat = translated().await;
    install(&chat.rig, 102, 102);
    chat.seal().await;
    let old = chat.part().reference.unwrap();
    assert_eq!(old.through.ordinal, 101);
    // The part left by the old program has a positional checkpoint of 101.
    // Its rows must not be used, even before background work catches up.
    install(&chat.rig, 100, 102);
    let runner = &chat.rig.runner;
    assert!(matches!(
        runner.sealed_now(&chat.rig.key).await.unwrap(),
        ForMove::Behind { total: 102, .. }
    ));
    chat.seal().await;
    let new = chat.part().reference.unwrap();
    assert_ne!(old.incarnation, new.incarnation);
    assert_eq!(
        (new.through.ordinal, new.through.tag_checkpoint),
        (102, 100)
    );
    install(&chat.rig, 100, 108);
    chat.seal().await;
    let next = chat.part().reference.unwrap();
    assert_eq!(next.incarnation, new.incarnation);
    assert_eq!(
        (next.through.ordinal, next.through.tag_checkpoint),
        (107, 105)
    );
}
