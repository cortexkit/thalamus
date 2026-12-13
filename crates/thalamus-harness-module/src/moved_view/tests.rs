use cortexkit_role_compaction::read::Entry;
use cortexkit_role_compaction::rules::{EditCost, ProviderRules, SignedParts};
use cortexkit_role_compaction::view::{Edit, EditOp, View};
use serde_json::json;

use super::*;
use crate::moved_view::put_with;
use crate::neutral::views::{InstallRefusal, Moved, Views};
use crate::neutral::{number_session, opencode2, Known};

fn rules() -> ProviderRules {
    ProviderRules::new(SignedParts::None, EditCost::Suffix)
}

/// A moved session's history as OpenCode 2 stores it: two turns, then a turn sent after
/// the move.
fn entries(moved: Option<&Moved>) -> Vec<Entry> {
    let row = |id: &str, kind: &str, created: u64, text: &str| {
        let mut row = json!({"id": id, "type": kind, "time": {"created": created}});
        if kind == "user" {
            row["text"] = json!(text);
        } else {
            row["time"]["completed"] = json!(created + 1);
            row["finish"] = json!("stop");
            row["content"] = json!([{"type": "text", "text": text}]);
        }
        row
    };
    let rows = vec![
        row("u1", "user", 1, "first"),
        row("a1", "assistant", 2, "one"),
        row("u2", "user", 4, "second"),
        row("a2", "assistant", 5, "two"),
        row("u3", "user", 7, "after the move"),
    ];
    let mut entries = opencode2::entries(&rows, 1, &Known::default()).unwrap();
    number_session(&mut entries, moved);
    entries
}

/// The provider's first view of the moved session: everything up to `a2` is cut.
fn first_view() -> View {
    View::seal(
        1,
        vec![Edit::new(
            1,
            EditOp::Cut {
                through: "a2".into(),
            },
        )],
    )
}

fn tags(entry: &Entry) -> Vec<Option<u64>> {
    entry.parts.iter().map(|part| part.tag).collect()
}

#[test]
fn a_moved_view_installs_once_and_new_parts_are_numbered_above_its_checkpoint() {
    let before = entries(None);
    let mut views = Views::default();
    views
        .install_moved(
            first_view(),
            40,
            &before,
            None,
            &rules(),
            cortexkit_compaction_view::rules::Floor::none(),
        )
        .unwrap();
    assert_eq!(views.applied, Some(first_view()), "applied at once");
    let moved = views.moved.clone().expect("numbering recorded");
    assert_eq!(
        moved,
        Moved {
            through: "a2".into(),
            checkpoint: 40
        }
    );
    let after = entries(Some(&moved));
    // The moved history keeps its numbers and checksums; the turn after the cut
    // continues above the provider's checkpoint.
    for (old, new) in before.iter().zip(&after).take(4) {
        assert_eq!(tags(old), tags(new));
        assert_eq!(old.digest, new.digest);
    }
    assert_eq!(tags(&after[4]), [Some(41)]);
    // A second install, or one on a session that has a view, is refused.
    assert_eq!(
        views.install_moved(
            first_view(),
            40,
            &after,
            None,
            &rules(),
            cortexkit_compaction_view::rules::Floor::none()
        ),
        Err(InstallRefusal::HasView)
    );
}

#[test]
fn a_moved_view_without_a_cut_or_that_doesnt_fit_is_refused_and_changes_nothing() {
    let entries = entries(None);
    let uncut = View::seal(
        1,
        vec![Edit::new(
            1,
            EditOp::Drop {
                mid: "a1".into(),
                part: None,
            },
        )],
    );
    let mut views = Views::default();
    assert_eq!(
        views.install_moved(
            uncut,
            40,
            &entries,
            None,
            &rules(),
            cortexkit_compaction_view::rules::Floor::none()
        ),
        Err(InstallRefusal::NoCut)
    );
    let elsewhere = View::seal(
        1,
        vec![Edit::new(
            1,
            EditOp::Cut {
                through: "gone".into(),
            },
        )],
    );
    assert!(matches!(
        views.install_moved(
            elsewhere,
            40,
            &entries,
            None,
            &rules(),
            cortexkit_compaction_view::rules::Floor::none()
        ),
        Err(InstallRefusal::Refused(_))
    ));
    assert_eq!(views, Views::default());
}

#[test]
fn a_waiting_view_is_checked_kept_once_and_removed() {
    let dir = tempfile::tempdir().unwrap();
    let folder = folder(dir.path());
    let answer = json!({"view": first_view(), "tag_checkpoint": 40}).to_string();
    let path = put(&folder, "ses_moved", answer.as_bytes()).unwrap();
    assert_eq!(path, folder.join("ses_moved.json"));
    let found = waiting(&folder, "ses_moved").unwrap().unwrap();
    assert_eq!(found.view, first_view());
    assert_eq!(found.tag_checkpoint, 40);
    assert!(
        put(&folder, "ses_moved", answer.as_bytes()).is_err(),
        "a waiting view is never replaced"
    );
    remove(&folder, "ses_moved").unwrap();
    assert!(waiting(&folder, "ses_moved").unwrap().is_none());
    // Not a session id, a tampered view, or a view without a cut.
    assert!(put(&folder, "../escape", answer.as_bytes()).is_err());
    let mut tampered = json!({"view": first_view(), "tag_checkpoint": 40});
    tampered["view"]["version"] = json!(2);
    assert!(check(tampered.to_string().as_bytes()).is_err());
    let uncut = json!({"view": View::seal(1, vec![]), "tag_checkpoint": 40});
    assert!(check(uncut.to_string().as_bytes()).is_err());
}

#[test]
fn a_view_that_appears_before_publication_is_not_replaced() {
    let dir = tempfile::tempdir().unwrap();
    let folder = folder(dir.path());
    let answer =
        |checkpoint| json!({"view": first_view(), "tag_checkpoint": checkpoint}).to_string();
    let first = answer(40);
    let other = answer(41);
    let result = put_with(&folder, "ses_moved", first.as_bytes(), |path| {
        assert!(!path.exists());
        std::fs::write(path, &other).unwrap();
    });

    assert_eq!(
        result,
        Err("a moved view already waits for ses_moved".into())
    );
    assert_eq!(
        std::fs::read(folder.join("ses_moved.json")).unwrap(),
        other.as_bytes()
    );
    assert_eq!(std::fs::read_dir(&folder).unwrap().count(), 1);
}

#[test]
fn arguments_are_checked_before_anything_is_read() {
    let parse = |args: &[&str]| parse(args.iter().map(OsString::from).collect());
    assert_eq!(
        parse(&["--data", "d", "--session", "ses_1", "--from", "v.json"]).unwrap(),
        Args {
            data: "d".into(),
            session: "ses_1".into(),
            from: "v.json".into(),
        }
    );
    assert!(parse(&["--data", "d", "--session", "ses_1"]).is_err());
    assert!(parse(&[
        "--data",
        "d",
        "--data",
        "e",
        "--session",
        "s",
        "--from",
        "f"
    ])
    .is_err());
    assert!(parse(&["--data", "d", "--session", "s", "--from", "f", "--bad"]).is_err());
}

/// A session name that cannot be used as a file name has no view to read or remove.
#[test]
fn a_name_no_file_can_have_has_no_waiting_view() {
    let dir = tempfile::tempdir().unwrap();
    assert!(waiting(dir.path(), "worker:example").unwrap().is_none());
    assert_eq!(remove(dir.path(), "worker:example"), Ok(()));
}

/// Magic Context's new move-in reply carries `source_state_kept` beside `view` and
/// `tag_checkpoint` (later replies may also carry `warnings`, `fallback_ranges`,
/// `consolidated_blocks`, `late_source_rows` and `source_advanced`). The published
/// `test-vectors/mc-move-in-reply-v1/retry-reply.json` still decodes byte for byte
/// through the one reader every move-in reply goes through (`check`, used both by
/// `install-moved-view` and by the runner's harness-move install path), and the view
/// it yields passes the same checks as today: its checksum holds and it has a cut.
#[test]
fn a_published_move_in_reply_with_source_state_kept_decodes_and_checks() {
    let bytes: &[u8] = include_bytes!("../../test-vectors/mc-move-in-reply-v1/retry-reply.json");
    let found = check(bytes).expect("the published move-in reply decodes");
    assert_eq!(found.tag_checkpoint, 42);
    assert_eq!(found.view.version, 1);
    assert!(found.view.verify(), "the published view's checksum holds");
    assert!(
        crate::neutral::views::cut_through(&found.view).is_some(),
        "the published view has a cut, so it covers the moved history"
    );
    // The same bytes travel through the moved-views folder untouched: the command
    // stores what it read, and the runner reads it back with the same check.
    let dir = tempfile::tempdir().unwrap();
    let folder = folder(dir.path());
    put(&folder, "ses_published", bytes).unwrap();
    assert_eq!(
        std::fs::read(folder.join("ses_published.json")).unwrap(),
        bytes,
        "the stored reply keeps the published bytes"
    );
    let reread = waiting(&folder, "ses_published").unwrap().unwrap();
    assert_eq!(reread.tag_checkpoint, found.tag_checkpoint);
    assert_eq!(reread.view, found.view);
}
