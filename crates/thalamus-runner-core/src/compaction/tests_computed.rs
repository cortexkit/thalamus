//! The engine rendering computed tag numbers: kept text gets its number, a dropped
//! counted part is left out but keeps its number, an image-only tool result shows
//! its label, and the model's text is numbered on every provider and cleaned by who
//! wrote it.
use super::*;
use crate::computed::{Observed, Tagger};

fn entry(ordinal: u64, role: &str, parts: &[(&str, &str)]) -> Transcript {
    Transcript {
        ordinal,
        mid: format!("m{ordinal}"),
        role: role.into(),
        completed_turn: true,
        keep_signed: false,
        tag_rendered: false,
        parts: parts
            .iter()
            .map(|(key, bytes)| Part {
                key: (*key).into(),
                bytes: (*bytes).into(),
            })
            .collect(),
    }
}

fn prepend(mid: &str, part: &str, number: u64) -> Edit {
    Edit::PrependTag {
        mid: mid.into(),
        part: part.into(),
        text: format!("§{number}§ "),
    }
}

fn replace(mid: &str, part: &str, text: &str) -> Edit {
    Edit::ReplaceText {
        mid: mid.into(),
        part: part.into(),
        text: text.into(),
    }
}

fn plan_of(boundary: Boundary) -> Vec<Edit> {
    let Boundary::View { plan, .. } = boundary else {
        panic!("no view applied: {boundary:?}")
    };
    plan.edits.iter().cloned().collect()
}

fn basis(checkpoint: u64) -> crate::computed::Basis {
    Basis::new(
        SESSION,
        "lineage",
        AnchorSource::Stored {
            checkpoint,
            cut: None,
        },
    )
}

#[test]
fn an_applied_view_tags_new_tail_parts_without_changing_its_version() {
    let dir = scratch();
    let db = open(dir.path());
    let engine = crate::test_support::engine(db, SESSION).unwrap();
    let v = kept(1);
    let mut transcript = transcript();
    engine
        .intake(&ViewReady::for_view(&v), &v, "lineage", &transcript, 2)
        .unwrap();
    let mut tagger = Tagger::new();
    tagger
        .observe(basis(0), &stream(&transcript), true)
        .unwrap();
    tagged(&engine, &transcript, &tagger.head().unwrap());
    transcript.push(entry(3, "user", &[("p3", "text3")]));
    assert_eq!(
        tagger
            .observe(basis(0), &stream(&transcript), true)
            .unwrap(),
        Observed::Extended
    );
    let Boundary::View { version, plan, .. } =
        tagged(&engine, &transcript, &tagger.head().unwrap())
    else {
        panic!()
    };
    assert_eq!(version, 1);
    assert_eq!(
        plan.edits.iter().cloned().collect::<Vec<_>>(),
        vec![
            prepend("m0", "p0", 1),
            prepend("m1", "p1", 2),
            prepend("m2", "p2", 3),
            prepend("m3", "p3", 4),
        ]
    );
}

/// A dropped counted part is left out of the request. Its number stays allocated, so
/// the parts after it keep theirs. A provider that wants the model to see a
/// placeholder sends one as the part's bytes.
#[test]
fn a_dropped_part_is_left_out_and_keeps_its_number() {
    let dir = scratch();
    let db = open(dir.path());
    let engine = crate::test_support::engine(db, SESSION).unwrap();
    let transcript = vec![
        entry(0, "user", &[("p0", "text0")]),
        entry(1, "tool", &[("call", "text result")]),
        entry(2, "user", &[("p2", "text2")]),
    ];
    let v = view(
        1,
        vec![ViewRange::keep_with_edits(
            0,
            3,
            vec![PartEdit::drop(1, "m1", "call")],
        )],
    );
    engine
        .intake(&ViewReady::for_view(&v), &v, "lineage", &transcript, 2)
        .unwrap();
    let numbers = numbering(&transcript, "lineage", 0);
    assert_eq!(
        plan_of(tagged(&engine, &transcript, &numbers)),
        vec![
            Edit::RemovePart {
                mid: "m1".into(),
                part: "call".into(),
            },
            prepend("m0", "p0", 1),
            prepend("m2", "p2", 3),
        ]
    );
}

#[test]
fn an_image_only_tool_result_renders_its_numbered_label() {
    let dir = scratch();
    let db = open(dir.path());
    let engine = crate::test_support::engine(db, SESSION).unwrap();
    let transcript = vec![
        entry(0, "user", &[("p0", "text0"), ("photo", "attachment")]),
        entry(1, "tool", &[("shot", "image")]),
        entry(2, "user", &[("p2", "text2")]),
    ];
    let v = kept(1);
    engine
        .intake(&ViewReady::for_view(&v), &v, "lineage", &transcript, 2)
        .unwrap();
    let numbers = numbering(&transcript, "lineage", 0);
    assert_eq!(
        plan_of(tagged(&engine, &transcript, &numbers)),
        vec![
            prepend("m0", "p0", 1),
            replace("m1", "shot", "§2§ [image]"),
            prepend("m2", "p2", 3),
        ]
    );
}

/// The model's text counts on every provider. A tag-rendering writer's text is
/// cleaned before its number goes in front; an untagged writer's text keeps its bytes
/// and only loses leading tag notation when rendered with a number.
#[test]
fn assistant_text_is_numbered_on_every_provider_and_cleaned_by_its_writer() {
    let mut transcript = vec![
        entry(0, "user", &[("p0", "text0")]),
        entry(
            1,
            "assistant",
            &[("p1", "text1 §7§"), ("thinking", "signed")],
        ),
        entry(2, "assistant", &[("p2", "text2 §8§")]),
    ];
    transcript[1].tag_rendered = true;
    let numbers = numbering(&transcript, "lineage", 0);
    let mut plans = Vec::new();
    for provider in ["anthropic", "openai", "google"] {
        let dir = scratch();
        let engine = crate::test_support::engine(open(dir.path()), SESSION).unwrap();
        plans.push(
            engine
                .prepare_initial(
                    Step {
                        lineage: "lineage",
                        transcript: &transcript,
                        tags: TagRender::Render(&numbers),
                        provider,
                        harness: &Host::default(),
                        signed_policy: SignedPolicy::StripCompletedOrDefer,
                        revert_below: 0,
                    },
                    Plan::default(),
                )
                .unwrap(),
        );
    }
    assert!(plans.windows(2).all(|pair| pair[0] == pair[1]));
    assert_eq!(
        plans[0].edits.iter().cloned().collect::<Vec<_>>(),
        vec![
            prepend("m0", "p0", 1),
            replace("m1", "p1", "§2§ text1"),
            prepend("m2", "p2", 3),
        ]
    );
    // Without tag rendering nothing is numbered, but a tag-rendering writer's text is
    // still shown cleaned.
    let dir = scratch();
    let engine = crate::test_support::engine(open(dir.path()), SESSION).unwrap();
    let off = engine
        .prepare_initial(
            Step {
                lineage: "lineage",
                transcript: &transcript,
                tags: TagRender::Off,
                provider: "anthropic",
                harness: &Host::default(),
                signed_policy: SignedPolicy::StripCompletedOrDefer,
                revert_below: 0,
            },
            Plan::default(),
        )
        .unwrap();
    assert_eq!(
        off.edits.iter().cloned().collect::<Vec<_>>(),
        vec![replace("m1", "p1", "text1")]
    );
}

/// The plan a long-lived engine builds step by step equals the plan a fresh engine
/// builds from a cold numbering of the same transcript, and a recomputed numbering
/// (another generation) rebuilds the cached plan rather than appending to it.
#[test]
fn computed_tail_matches_cold_reopen_in_the_engine() {
    let dir = scratch();
    let db = open(dir.path());
    let engine = crate::test_support::engine(db, SESSION).unwrap();
    let v = kept(1);
    let mut transcript = transcript();
    engine
        .intake(&ViewReady::for_view(&v), &v, "lineage", &transcript, 2)
        .unwrap();
    let mut tagger = Tagger::new();
    for n in 3..8 {
        tagger
            .observe(basis(5), &stream(&transcript), true)
            .unwrap();
        tagged(&engine, &transcript, &tagger.head().unwrap());
        let role = if n % 2 == 0 { "user" } else { "assistant" };
        transcript.push(entry(n, role, &[(&format!("p{n}"), &format!("text{n}"))]));
    }
    tagger
        .observe(basis(5), &stream(&transcript), true)
        .unwrap();
    let warm = plan_of(tagged(&engine, &transcript, &tagger.head().unwrap()));

    let cold_dir = scratch();
    let cold_engine = crate::test_support::engine(open(cold_dir.path()), SESSION).unwrap();
    cold_engine
        .intake(&ViewReady::for_view(&v), &v, "lineage", &transcript, 2)
        .unwrap();
    let cold = plan_of(tagged(
        &cold_engine,
        &transcript,
        &numbering(&transcript, "lineage", 5),
    ));
    let sorted = |mut edits: Vec<Edit>| {
        edits.sort_by_key(|edit| format!("{edit:?}"));
        edits
    };
    assert_eq!(sorted(warm), sorted(cold.clone()));

    // A new numbering of the same parts from another checkpoint shows other numbers;
    // the engine rebuilds instead of keeping the earlier prefixes.
    let moved = numbering(&transcript, "lineage", 50);
    let rebuilt = plan_of(tagged(&engine, &transcript, &moved));
    assert!(rebuilt.contains(&prepend("m0", "p0", 51)));
    assert!(!rebuilt.contains(&prepend("m0", "p0", 6)));
    assert_eq!(rebuilt.len(), cold.len());
}
