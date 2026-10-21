//! An incomplete tag batch fails before preparation returns model bytes or freezes
//! whether an assistant text part will carry a prefix on future requests.
use super::*;

struct AdmittedText;
impl Harness for AdmittedText {
    fn is_text(&self, _: &Part) -> bool {
        true
    }
    fn is_signed_reasoning(&self, _: &Part) -> bool {
        false
    }
    fn tool_pair_split(&self, _: &[Transcript], _: &Plan) -> bool {
        false
    }
}

#[test]
fn catchup_does_not_rewrite_previously_sent_user_bytes() {
    let dir = scratch();
    let db = open(dir.path());
    let ledger = crate::test_support::ledger(db.clone()).unwrap();
    let transcript = vec![Transcript {
        ordinal: 0,
        mid: "user".into(),
        role: "user".into(),
        completed_turn: true,
        parts: vec![Part {
            key: "0".into(),
            bytes: "text already sent".into(),
        }],
    }];
    let host = AdmittedText;
    let render = |engine: &Engine| {
        engine.prepare_initial(
            Step {
                lineage: "lineage",
                transcript: &transcript,
                ledger: &ledger,
                render_tags: true,
                provider: "anthropic",
                render_assistant_text_tags: true,
                harness: &host,
                signed_policy: SignedPolicy::StripCompletedOrDefer,
                revert_below: 0,
            },
            Plan::default(),
        )
    };
    let engine = crate::test_support::engine(db.clone(), SESSION).unwrap();
    assert!(
        matches!(render(&engine), Err(store::Error::Invalid(reason)) if reason == "tag_assignments_not_ready")
    );
    ledger
        .assign(
            SESSION,
            "lineage",
            NewPart {
                mid: "user",
                part: 0,
                kind: &PartKind::new("text").unwrap(),
                digest: &crate::part_digest("text already sent"),
                content: "text already sent",
            },
        )
        .unwrap();
    let sent = render(&engine).unwrap();
    assert_eq!(
        sent.edits.iter().collect::<Vec<_>>(),
        vec![&Edit::PrependTag {
            mid: "user".into(),
            part: "0".into(),
            text: "§1§ ".into(),
        }]
    );
    assert_eq!(render(&engine).unwrap(), sent);
    drop(engine);
    let engine = crate::test_support::engine(db, SESSION).unwrap();
    assert_eq!(render(&engine).unwrap(), sent);
}

#[test]
fn non_rendering_request_cannot_freeze_a_missing_assignment() {
    let dir = scratch();
    let db = open(dir.path());
    let ledger = crate::test_support::ledger(db.clone()).unwrap();
    let transcript = vec![Transcript {
        ordinal: 0,
        mid: "assistant".into(),
        role: "assistant".into(),
        completed_turn: true,
        parts: vec![Part {
            key: "0".into(),
            bytes: "text".into(),
        }],
    }];
    let host = AdmittedText;
    let render = |engine: &Engine, render_tags| {
        engine.prepare_initial(
            Step {
                lineage: "lineage",
                transcript: &transcript,
                ledger: &ledger,
                render_tags,
                provider: "anthropic",
                render_assistant_text_tags: true,
                harness: &host,
                signed_policy: SignedPolicy::StripCompletedOrDefer,
                revert_below: 0,
            },
            Plan::default(),
        )
    };
    let engine = crate::test_support::engine(db.clone(), SESSION).unwrap();
    assert!(
        matches!(render(&engine, false), Err(store::Error::Invalid(reason)) if reason == "tag_assignments_not_ready")
    );
    ledger
        .assign(
            SESSION,
            "lineage",
            NewPart {
                mid: "assistant",
                part: 0,
                kind: &PartKind::new("text").unwrap(),
                digest: &crate::part_digest("text"),
                content: "text",
            },
        )
        .unwrap();
    drop(engine);
    let engine = crate::test_support::engine(db, SESSION).unwrap();
    assert!(render(&engine, true).unwrap().edits.iter().any(|edit| matches!(edit, Edit::PrependTag { mid, part, text } if mid == "assistant" && part == "0" && text == "§1§ ")));
}
