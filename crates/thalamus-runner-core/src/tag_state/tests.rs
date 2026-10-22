use super::*;
use crate::compaction::tests::{open, scratch};

const SESSION: &str = "session";

#[test]
fn a_new_session_starts_at_checkpoint_zero_and_folds_only_forward() {
    let dir = scratch();
    let tags = crate::test_support::tag_store(open(dir.path())).unwrap();
    assert_eq!(
        tags.anchor(SESSION).unwrap(),
        AnchorSource::Stored {
            checkpoint: 0,
            cut: None
        }
    );
    tags.fold(SESSION, 12, "m7").unwrap();
    assert_eq!(
        tags.anchor(SESSION).unwrap(),
        AnchorSource::Stored {
            checkpoint: 12,
            cut: Some("m7".into())
        }
    );
    assert!(matches!(
        tags.fold(SESSION, 11, "m9"),
        Err(TagError::CheckpointBackwards {
            stored: 12,
            offered: 11,
            ..
        })
    ));
    tags.restart(SESSION, 40).unwrap();
    assert_eq!(
        tags.anchor(SESSION).unwrap(),
        AnchorSource::Stored {
            checkpoint: 40,
            cut: None
        }
    );
    assert!(tags.exposed(SESSION).unwrap() >= 40);
}

#[test]
fn the_exposed_bound_only_rises_and_counts_the_rise_on_the_clock() {
    let dir = scratch();
    let db = open(dir.path());
    let tags = crate::test_support::tag_store(db.clone()).unwrap();
    let clock = || -> i64 {
        db.with_read(|conn| {
            conn.query_row(
                "SELECT value FROM high_water_clock WHERE family = ?1",
                [crate::high_water::TAGS.name],
                |row| row.get(0),
            )
        })
        .unwrap()
    };
    let before = clock();
    assert_eq!(tags.expose(SESSION, 5).unwrap(), 5);
    assert_eq!(clock() - before, 5);
    assert_eq!(tags.expose(SESSION, 3).unwrap(), 5);
    assert_eq!(tags.expose(SESSION, 9).unwrap(), 9);
    assert_eq!(
        clock() - before,
        9,
        "one count per number of rise, never per part"
    );
    assert_eq!(tags.exposed(SESSION).unwrap(), 9);
    // Erasing a session's content keeps the bound, so a later lineage stays above it.
    tags.fold(SESSION, 4, "m2").unwrap();
    tags.erase_session(SESSION).unwrap();
    assert_eq!(tags.exposed(SESSION).unwrap(), 9);
    assert_eq!(
        tags.anchor(SESSION).unwrap(),
        AnchorSource::Stored {
            checkpoint: 0,
            cut: None
        }
    );
}

/// A store an earlier build wrote one number per part into is refused for that
/// session by name: numbering it under the computed rules could change the numbers the
/// model saw for its parts, on the same lineage.
#[test]
fn a_session_with_per_part_rows_from_an_earlier_build_is_refused() {
    let dir = scratch();
    let db = open(dir.path());
    let tags = crate::test_support::tag_store(db.clone()).unwrap();
    db.with_conn_fenced(|tx| {
        tx.execute_batch(
            "INSERT INTO runner_tag_session VALUES ('old', 1, 2, NULL, NULL);
             INSERT INTO runner_tag_message VALUES ('old', 'm0', 1, 'lineage');
             INSERT INTO runner_tag_part VALUES ('old', 'm0', 0, 1, 'text', 'd', 'hello');",
        )
    })
    .unwrap();
    assert!(matches!(
        tags.anchor("old"),
        Err(TagError::LegacyTagRows { session }) if session == "old"
    ));
    assert!(matches!(
        tags.fold("old", 3, "m0"),
        Err(TagError::LegacyTagRows { .. })
    ));
    assert!(
        tags.anchor(SESSION).is_ok(),
        "other sessions are unaffected"
    );
}

/// A Setup checkpoint anchors a session that has none, once: a later Setup with the
/// same checkpoint, or an anchor a restore wrote, is kept. A session that already
/// showed numbers without an anchor is refused rather than renumbered.
#[test]
fn a_setup_checkpoint_anchors_once_and_never_after_numbers_were_shown() {
    let dir = scratch();
    let tags = crate::test_support::tag_store(open(dir.path())).unwrap();
    assert!(tags.setup_checkpoint(SESSION, 500, Some("m3")).unwrap());
    assert_eq!(
        tags.anchor(SESSION).unwrap(),
        AnchorSource::Stored {
            checkpoint: 500,
            cut: Some("m3".into())
        }
    );
    assert!(!tags.setup_checkpoint(SESSION, 500, Some("m3")).unwrap());
    tags.restart("restored", 900).unwrap();
    assert!(!tags.setup_checkpoint("restored", 500, None).unwrap());
    assert_eq!(
        tags.anchor("restored").unwrap(),
        AnchorSource::Stored {
            checkpoint: 900,
            cut: None
        }
    );
    tags.expose("shown", 2).unwrap();
    assert!(matches!(
        tags.setup_checkpoint("shown", 500, None),
        Err(TagError::NumberedBeforeCheckpoint { session }) if session == "shown"
    ));
    assert_eq!(
        tags.anchor("shown").unwrap(),
        AnchorSource::Stored {
            checkpoint: 0,
            cut: None
        }
    );
}
