//! A numbering that does not cover the transcript fails before preparation returns
//! model bytes: the model never sees a counted part without its number.
use super::*;

fn user_text(mid: &str, text: &str) -> Transcript {
    Transcript {
        ordinal: 0,
        mid: mid.into(),
        role: "user".into(),
        completed_turn: true,
        keep_signed: false,
        tag_rendered: false,
        parts: vec![Part {
            key: "0".into(),
            bytes: text.into(),
        }],
    }
}

fn render(
    engine: &Engine,
    transcript: &[Transcript],
    tags: TagRender<'_>,
) -> Result<Plan, store::Error> {
    engine.prepare_initial(
        Step {
            lineage: "lineage",
            transcript,
            tags,
            provider: "anthropic",
            harness: &Host::default(),
            signed_policy: SignedPolicy::StripCompletedOrDefer,
            revert_below: 0,
        },
        Plan::default(),
    )
}

#[test]
fn catchup_does_not_rewrite_previously_sent_user_bytes() {
    let dir = scratch();
    let db = open(dir.path());
    let transcript = vec![user_text("user", "text already sent")];
    let behind = numbering(&[], "lineage", 0);
    let engine = crate::test_support::engine(db.clone(), SESSION).unwrap();
    assert!(
        matches!(render(&engine, &transcript, TagRender::Render(&behind)), Err(store::Error::Invalid(reason)) if reason == "tag_numbering_not_ready")
    );
    let current = numbering(&transcript, "lineage", 0);
    let sent = render(&engine, &transcript, TagRender::Render(&current)).unwrap();
    assert_eq!(
        sent.edits.iter().collect::<Vec<_>>(),
        vec![&Edit::PrependTag {
            mid: "user".into(),
            part: "0".into(),
            text: "§1§ ".into(),
        }]
    );
    assert_eq!(
        render(&engine, &transcript, TagRender::Render(&current)).unwrap(),
        sent
    );
    drop(engine);
    let engine = crate::test_support::engine(db, SESSION).unwrap();
    let reopened = numbering(&transcript, "lineage", 0);
    assert_eq!(
        render(&engine, &transcript, TagRender::Render(&reopened)).unwrap(),
        sent
    );
}

#[test]
fn a_non_rendering_boundary_does_not_excuse_a_later_missing_number() {
    let dir = scratch();
    let db = open(dir.path());
    let transcript = vec![user_text("user", "text")];
    let engine = crate::test_support::engine(db.clone(), SESSION).unwrap();
    assert_eq!(
        render(&engine, &transcript, TagRender::Off).unwrap(),
        Plan::default()
    );
    let behind = numbering(&[], "lineage", 0);
    assert!(
        matches!(render(&engine, &transcript, TagRender::Render(&behind)), Err(store::Error::Invalid(reason)) if reason == "tag_numbering_not_ready")
    );
    let current = numbering(&transcript, "lineage", 0);
    assert!(render(&engine, &transcript, TagRender::Render(&current))
        .unwrap()
        .edits
        .iter()
        .any(|edit| matches!(edit, Edit::PrependTag { mid, part, text } if mid == "user" && part == "0" && text == "§1§ ")));
}
