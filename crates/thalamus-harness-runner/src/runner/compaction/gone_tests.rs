//! A view that no longer fits the session's history, as the stand-in host sees each
//! operation read it: an undo behind the applied view's cut, a step that finds its window
//! stale, a moved session's first view whose window is missing, a view handed over whose
//! edit names an entry at or before its own cut, and a view whose numbers the requests
//! never recorded. Once a cut exists, no operation lists the session from its start,
//! except the render of a session no move or written marker cut: with no view, its
//! request carries its whole history.
//!
//! The provider-facing bodies these cases produce are pinned as the published samples in
//! `test-vectors/compaction-undo-v1`.

use std::sync::atomic::Ordering;
use std::sync::Arc;

use cortexkit_role_compaction::read::Role;
use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
use serde_json::{json, Value};

use super::rig::{surface, Rig, Shape};
use super::undo_tests::undo;

/// What cut the session's history besides its view.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Kind {
    /// Nothing: the session never had a host marker and never moved.
    Plain,
    /// The host wrote its compaction marker at the view's cut.
    Marker,
    /// The session moved here from another host, its first view cutting through row 4.
    Moved,
}

/// Compare `body` with the sample `name` of `compaction-undo-v1`, or write it there when
/// `THALAMUS_WRITE_COMPACTION_UNDO_V1` is set.
fn pin(name: &str, body: &Value) {
    let dir = std::path::Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../thalamus-harness-module"
    ))
    .join("test-vectors/compaction-undo-v1");
    let mut bytes = serde_json::to_vec_pretty(body).unwrap();
    bytes.push(b'\n');
    if std::env::var_os("THALAMUS_WRITE_COMPACTION_UNDO_V1").is_some() {
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(name), &bytes).unwrap();
        return;
    }
    let pinned = std::fs::read(dir.join(name))
        .unwrap_or_else(|error| panic!("the sample {name} isn't committed: {error}"));
    assert_eq!(
        String::from_utf8_lossy(&pinned),
        String::from_utf8_lossy(&bytes),
        "the body of {name} changed; publish a new sample set instead"
    );
}

/// The id of row `n` of the host's transcript.
fn row_id(rig: &Rig, n: usize) -> String {
    rig.host.rows.lock().unwrap()[n]["id"]
        .as_str()
        .unwrap()
        .to_owned()
}

/// Where row `id` sits in the host's transcript.
fn row_of(rig: &Rig, id: &str) -> usize {
    rig.host
        .rows
        .lock()
        .unwrap()
        .iter()
        .position(|row| row["id"] == id)
        .unwrap()
}

/// Reads of the stand-in host that listed the session from its start.
fn from_start(rig: &Rig) -> usize {
    rig.host.reads().0
}

/// A session whose applied view cuts with a window after its cut, of `kind`, with the
/// provider's calls recorded from here on.
async fn cut_session(shape: Shape, kind: Kind) -> Rig {
    let (system, tools) = surface();
    let mut rig = Rig::new(shape, shape.turns(0, 12, 1, 1_000)).await;
    rig.index();
    if kind == Kind::Moved {
        rig.move_in(4, 1_000);
        rig.step(&system, &tools).await;
    } else {
        rig.set_up(&system, &tools).await;
    }
    rig.hand_over(6).await;
    rig.step(&system, &tools).await;
    if kind == Kind::Marker {
        let mut stored = rig.stored();
        let views = Arc::make_mut(&mut stored.views);
        let base = views.base.clone().expect("the applied view's window");
        views.marker = Some(crate::neutral::views::Marker {
            version: views.applied.as_ref().unwrap().version,
            through: base.through,
            id: "marker".into(),
            checkpoint: base.checkpoint,
            asked_at_ms: 0,
            written: true,
        });
        rig.compaction()
            .sessions
            .store_for_test()
            .put(&rig.key, &stored)
            .unwrap();
    }
    rig.mc.unrecorded.store(false, Ordering::Relaxed);
    rig
}

/// Two `session.entries` pages from the session's first entry, as a provider rebuilding
/// its state reads them.
async fn two_pages(rig: &Rig) {
    let mut select = json!({"by": "after", "limit": 3});
    for _ in 0..2 {
        let page = rig
            .runner
            .compaction_serve(
                &rig.provider,
                cortexkit_role_compaction::ops::SESSION_ENTRIES,
                json!({"select": select.clone(), "detail": "compact"}),
            )
            .await
            .unwrap_or_else(|refusal| panic!("a page was refused: {refusal:?}"));
        assert!(!page["entries"].as_array().unwrap().is_empty(), "{page}");
        select["after_ordinal"] = json!(page["next_after"].as_u64().expect("a second page"));
    }
}

/// The provider's notices that carry an event named `event`.
fn notices_with(rig: &Rig, event: &str) -> Vec<Value> {
    rig.mc
        .calls_to("compaction.notice")
        .into_iter()
        .map(|call| call["params"].clone())
        .filter(|notice| {
            notice["events"]
                .as_array()
                .is_some_and(|events| events.iter().any(|e| e["event"] == event))
        })
        .collect()
}

#[tokio::test]
async fn a_rewrite_during_an_unanswered_notice_is_sent_with_the_new_transcript() {
    let rig = cut_session(Shape::Opencode2, Kind::Plain).await;
    let base = rig.stored().views.base.clone().unwrap();
    let cut = row_of(&rig, &base.through);
    let (entered, in_transit) = tokio::sync::oneshot::channel();
    let (release, released) = tokio::sync::oneshot::channel();
    *rig.mc.notice_gate.lock().unwrap() = Some((entered, released));

    rig.prompt();
    rig.index();
    rig.runner.compaction_wrote(&rig.key);
    tokio::time::timeout(std::time::Duration::from_secs(2), in_transit)
        .await
        .expect("the first notice entered the transport")
        .unwrap();

    undo(&rig, rig.next() - cut).await;
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    let (entries, _) = rig
        .runner
        .compaction_entries(&rig.key, &session)
        .await
        .unwrap();
    let newest = &entries.last().unwrap().mid;
    assert_ne!(newest, &base.through);
    release.send(()).unwrap();

    let notice = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            if let Some(notice) = notices_with(&rig, "transcript_changed").into_iter().next() {
                break notice;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the rewrite notice went out after the first notice");
    assert_eq!(notice["newest"]["mid"], *newest, "{notice}");
    let survivor = entries.last().unwrap().ordinal;
    assert!(
        notice["entries"]
            .as_array()
            .into_iter()
            .flatten()
            .all(|entry| {
                entry["ordinal"]
                    .as_u64()
                    .is_some_and(|ordinal| ordinal <= survivor)
            }),
        "{notice}"
    );
}

#[tokio::test]
async fn compaction_rides_send_the_owed_notice_first() {
    for after_refusal in [false, true] {
        let mut rig = cut_session(Shape::Opencode2, Kind::Plain).await;
        let (entered, in_transit) = tokio::sync::oneshot::channel();
        let (release, released) = tokio::sync::oneshot::channel();
        *rig.mc.notice_gate.lock().unwrap() = Some((entered, released));
        rig.prompt();
        rig.index();
        rig.runner.compaction_wrote(&rig.key);
        tokio::time::timeout(std::time::Duration::from_secs(2), in_transit)
            .await
            .expect("the notice entered the transport")
            .unwrap();

        let (system, tools) = surface();
        let mc = rig.mc.clone();
        let mut ride = std::pin::pin!(async {
            if after_refusal {
                rig.runner
                    .ride_after_length_refusal(&rig.key, Some(500))
                    .await
                    .unwrap();
            } else {
                rig.step(&format!("{system}\nnew system instruction"), &tools)
                    .await;
            }
        });
        assert!(
            futures_util::poll!(&mut ride).is_pending(),
            "the ride overran its notice (after refusal: {after_refusal})"
        );
        release.send(()).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), ride)
            .await
            .expect("the ride proceeded when the notice arrived");
        let calls = mc.calls.lock().unwrap();
        let methods: Vec<_> = calls
            .iter()
            .map(|call| call["method"].as_str().unwrap())
            .collect();
        assert!(
            methods.starts_with(&["compaction.notice", "compaction.ride"]),
            "{methods:?}"
        );
    }
}

/// An undo that removes the applied view's cut and the message before it. The step that
/// follows, the notice and two pages of the provider's rebuild read the session from its
/// start only for a plain session's render. The notice reports the change from at or
/// before the cut, and the view refused naming the cut.
async fn an_undo_behind_the_cut(shape: Shape, kind: Kind) -> Value {
    let (system, tools) = surface();
    let mut rig = cut_session(shape, kind).await;
    let stored = rig.stored();
    let base = stored
        .views
        .base
        .clone()
        .expect("the applied view's window");
    let version = stored.views.applied.as_ref().unwrap().version;
    let at = row_of(&rig, &base.through);
    let rows = rig.host.rows.lock().unwrap().len();
    undo(&rig, rows - at + 1).await;
    let before = from_start(&rig);
    let step = rig.try_step(&system, &tools).await;
    rig.runner.compaction_notify(&rig.key).await.unwrap();
    two_pages(&rig).await;
    let expected = usize::from(kind == Kind::Plain);
    assert_eq!(
        from_start(&rig) - before,
        expected,
        "{kind:?}: reads that listed the session from its start"
    );
    match kind {
        Kind::Plain => assert!(step.is_ok(), "{step:?}"),
        _ => assert_eq!(
            step.unwrap_err().code,
            "compaction_unavailable",
            "{kind:?}: a step with no view over history a cut left behind"
        ),
    }
    let notices = notices_with(&rig, "view_refused");
    assert_eq!(notices.len(), 1, "{notices:#?}");
    let notice = notices[0].clone();
    let events = notice["events"].as_array().unwrap();
    let changed = events
        .iter()
        .find(|event| event["event"] == "transcript_changed")
        .unwrap_or_else(|| panic!("no transcript_changed: {notice}"));
    let from = changed["from_ordinal"].as_u64().unwrap();
    assert!(
        from <= base.ordinal,
        "{from} is after the cut's {}",
        base.ordinal
    );
    let refused = events
        .iter()
        .find(|event| event["event"] == "view_refused")
        .unwrap();
    assert_eq!(refused["version"], version);
    assert_eq!(
        refused["refusal"],
        json!({"code": "unknown_message", "mid": base.through})
    );
    for entry in notice["entries"].as_array().into_iter().flatten() {
        assert!(entry["ordinal"].as_u64().unwrap() >= from, "{entry}");
    }
    // The session's newest message as the undo left it, not an emptied session.
    assert_eq!(notice["newest"]["ordinal"], from, "{notice}");
    let stored = rig.stored();
    assert!(stored.views.applied.is_none());
    assert!(stored.views.base.is_none());
    notice
}

#[tokio::test]
async fn opencode2_an_undo_behind_the_cut_renders_a_plain_session_unreduced() {
    an_undo_behind_the_cut(Shape::Opencode2, Kind::Plain).await;
}

#[tokio::test]
async fn pi_an_undo_behind_the_cut_renders_a_plain_session_unreduced() {
    an_undo_behind_the_cut(Shape::Pi, Kind::Plain).await;
}

#[tokio::test]
async fn claude_code_an_undo_behind_the_cut_renders_a_plain_session_unreduced() {
    an_undo_behind_the_cut(Shape::ClaudeCode, Kind::Plain).await;
}

#[tokio::test]
async fn opencode2_an_undo_behind_the_cut_withholds_a_marker_session_without_reading_it() {
    let notice = an_undo_behind_the_cut(Shape::Opencode2, Kind::Marker).await;
    pin("a-undo-notice.json", &notice);
}

#[tokio::test]
async fn pi_an_undo_behind_the_cut_withholds_a_marker_session_without_reading_it() {
    an_undo_behind_the_cut(Shape::Pi, Kind::Marker).await;
}

#[tokio::test]
async fn opencode2_an_undo_behind_the_cut_withholds_a_moved_session_without_reading_it() {
    an_undo_behind_the_cut(Shape::Opencode2, Kind::Moved).await;
}

/// A marker session whose view went, with a pending view the step boundary refuses: the
/// step finds its window stale and is withheld without a read, and the notice reports
/// the refusal with no `transcript_changed` beside it.
async fn a_stale_window(shape: Shape) -> Value {
    let (system, tools) = surface();
    let mut rig = cut_session(shape, Kind::Marker).await;
    let mut stored = rig.stored();
    let base = stored.views.base.clone().unwrap();
    let at = row_of(&rig, &base.through);
    let (cut, dropped) = (row_id(&rig, at + 1), row_id(&rig, at + 2));
    let version = rig.version + 1;
    rig.version = version;
    // The applied view went with its window; reads start at that window's cut. Set as
    // stored state, so a build without the anchor reads the same views.
    let mut views = serde_json::to_value(&*stored.views).unwrap();
    views["applied"] = Value::Null;
    views["base"] = Value::Null;
    views["anchor"] = json!(base.through);
    views["pending"] = serde_json::to_value(View::seal(
        version,
        vec![
            Edit::new(version, EditOp::Cut { through: cut }),
            Edit::new(
                version,
                EditOp::Drop {
                    mid: dropped,
                    part: Some("99".into()),
                },
            ),
        ],
    ))
    .unwrap();
    stored.views = Arc::new(serde_json::from_value(views).unwrap());
    rig.compaction()
        .sessions
        .store_for_test()
        .put(&rig.key, &stored)
        .unwrap();
    let before = from_start(&rig);
    let step = rig.try_step(&system, &tools).await;
    rig.runner.compaction_notify(&rig.key).await.unwrap();
    assert_eq!(
        from_start(&rig) - before,
        0,
        "a read listed the session from its start"
    );
    assert_eq!(step.unwrap_err().code, "compaction_unavailable");
    let notices = notices_with(&rig, "view_refused");
    assert_eq!(notices.len(), 1, "{notices:#?}");
    let notice = notices[0].clone();
    let events = notice["events"].as_array().unwrap();
    assert!(
        events
            .iter()
            .all(|event| event["event"] != "transcript_changed"),
        "{notice}"
    );
    let refused = events
        .iter()
        .find(|event| event["event"] == "view_refused")
        .unwrap();
    assert_eq!(refused["version"], version);
    assert_eq!(refused["refusal"]["code"], "unknown_part", "{refused}");
    assert!(rig.stored().views.pending.is_none());
    notice
}

#[tokio::test]
async fn opencode2_a_stale_window_is_withheld_without_reading_the_session() {
    let notice = a_stale_window(Shape::Opencode2).await;
    pin("b-stale-window-notice.json", &notice);
}

#[tokio::test]
async fn pi_a_stale_window_is_withheld_without_reading_the_session() {
    a_stale_window(Shape::Pi).await;
}

/// `session.apply_view` with `edits` after a summary at the start, on a session whose
/// window starts after row `cut`.
async fn hand_over(rig: &mut Rig, edits: Vec<EditOp>) -> Value {
    rig.version += 1;
    let version = rig.version;
    let mut all = vec![Edit::new(
        version,
        EditOp::Insert {
            at: InsertAt::Start,
            message: InsertedMessage::new("head", Role::User, vec!["summary".into()]),
        },
    )];
    all.extend(edits.into_iter().map(|op| Edit::new(version, op)));
    rig.runner
        .compaction_serve(
            &rig.provider,
            cortexkit_role_compaction::ops::SESSION_APPLY_VIEW,
            json!({"view": View::seal(version, all)}),
        )
        .await
        .unwrap_or_else(|refusal| panic!("apply_view failed: {refusal:?}"))
}

/// A view handed over whose drop names the message before its own cut is refused
/// `edit_before_cut`, naming that edit and message, without a read of history before the
/// window. A drop of the cut's own message is refused the same way. An insert at the start
/// and one before the first message after the cut are kept.
async fn an_edit_before_its_own_cut(shape: Shape) -> Value {
    let mut rig = cut_session(shape, Kind::Plain).await;
    let base = rig.stored().views.base.clone().unwrap();
    let at = row_of(&rig, &base.through);
    let cut = row_id(&rig, at + 2);
    let before = from_start(&rig);
    let answer = hand_over(
        &mut rig,
        vec![
            EditOp::Cut {
                through: cut.clone(),
            },
            EditOp::Drop {
                mid: base.through.clone(),
                part: None,
            },
        ],
    )
    .await;
    assert_eq!(
        from_start(&rig) - before,
        0,
        "a read listed the session from its start"
    );
    assert_eq!(
        answer,
        json!({"answer": "refused", "refusal": {"code": "edit_before_cut", "index": 2,
            "mid": base.through}})
    );
    let own = hand_over(
        &mut rig,
        vec![
            EditOp::Cut {
                through: cut.clone(),
            },
            EditOp::Drop {
                mid: cut.clone(),
                part: None,
            },
        ],
    )
    .await;
    assert_eq!(own["refusal"]["code"], "edit_before_cut", "{own}");
    assert_eq!(own["refusal"]["mid"], cut.as_str(), "{own}");
    let next = row_id(&rig, at + 3);
    let kept = hand_over(
        &mut rig,
        vec![
            EditOp::Cut { through: cut },
            EditOp::Insert {
                at: InsertAt::Before(next),
                message: InsertedMessage::new("note", Role::User, vec!["kept".into()]),
            },
        ],
    )
    .await;
    assert_eq!(kept, json!({"answer": "accepted"}));
    assert_eq!(from_start(&rig) - before, 0);
    answer
}

#[tokio::test]
async fn opencode2_an_edit_before_its_own_cut_is_refused_by_name() {
    let answer = an_edit_before_its_own_cut(Shape::Opencode2).await;
    pin("c-apply-view-edit-before-cut.json", &answer);
}

#[tokio::test]
async fn pi_an_edit_before_its_own_cut_is_refused_by_name() {
    an_edit_before_its_own_cut(Shape::Pi).await;
}

#[tokio::test]
async fn claude_code_an_edit_before_its_own_cut_is_refused_by_name() {
    an_edit_before_its_own_cut(Shape::ClaudeCode).await;
}

/// A moved session's first view whose cut the host doesn't hold is refused at install,
/// and its step with it, without a read of the moved history.
#[tokio::test]
async fn a_moved_first_view_missing_its_window_is_refused_without_a_read() {
    let (system, tools) = surface();
    let shape = Shape::Opencode2;
    let mut rig = Rig::new(shape, shape.turns(0, 12, 1, 1_000)).await;
    rig.index();
    rig.move_in(999, 1_000);
    let before = from_start(&rig);
    let step = rig.try_step(&system, &tools).await;
    assert_eq!(
        from_start(&rig) - before,
        0,
        "a read listed the moved history"
    );
    let refusal = step.unwrap_err();
    assert_eq!(refusal.code, "compaction_unavailable", "{refusal:?}");
    assert!(refusal.message.contains("UnknownMessage"), "{refusal:?}");
}

/// A pending view whose window the requests never recorded numbers for is read from the
/// index's number rows, with its cut read by id, not from the session's start.
#[tokio::test]
async fn a_view_without_recorded_numbers_is_numbered_from_the_index() {
    let (system, tools) = surface();
    let shape = Shape::Opencode2;
    let mut rig = Rig::new(shape, shape.turns(0, 12, 1, 1_000)).await;
    rig.records = false;
    rig.index();
    rig.set_up(&system, &tools).await;
    rig.hand_over(6).await;
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    let before = from_start(&rig);
    let (entries, window) = rig
        .runner
        .compaction_entries(&rig.key, &session)
        .await
        .unwrap();
    assert_eq!(
        from_start(&rig) - before,
        0,
        "a read listed the session from its start"
    );
    let whole = rig
        .runner
        .whole_transcript(&rig.key, &session)
        .await
        .unwrap()
        .1;
    let window = window.expect("the pending view's window");
    let at = whole
        .iter()
        .position(|entry| entry.mid == window.through)
        .unwrap();
    assert_eq!(entries, whole[at + 1..]);
}

/// The published samples are the bytes `SHA256SUMS` names, README included.
#[test]
fn the_samples_match_their_checksums() {
    use sha2::Digest;
    let dir = std::path::Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../thalamus-harness-module"
    ))
    .join("test-vectors/compaction-undo-v1");
    let sums = std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap();
    let mut named = Vec::new();
    for line in sums.lines() {
        let (sum, name) = line.split_once("  ").unwrap();
        let bytes = std::fs::read(dir.join(name)).unwrap();
        let actual: String = sha2::Sha256::digest(&bytes)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        assert_eq!(actual, sum, "{name}");
        named.push(name.to_owned());
    }
    named.sort();
    assert_eq!(
        named,
        [
            "README.md",
            "a-undo-notice.json",
            "b-stale-window-notice.json",
            "c-apply-view-edit-before-cut.json"
        ]
    );
}
