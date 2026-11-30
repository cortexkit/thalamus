use cortexkit_role_compaction::read::{Detail, Entry, ReadRequest, Select};
use cortexkit_role_compaction::setup::ModelRef;
use cortexkit_role_compaction::view::{Edit, EditOp, View};
use cortexkit_role_compaction::wire::codes;
use serde_json::json;

use super::{before_window, page_ends_within, selection, serve, Before, Selection, Served};
use crate::neutral::setup::rules;
use crate::neutral::store::Stored;
use crate::neutral::views::WindowBase;
use crate::neutral::{number, opencode2, Known};

fn entries() -> Vec<Entry> {
    let messages = vec![
        json!({"id": "u1", "type": "user", "time": {"created": 1}, "text": "hello"}),
        json!({"id": "a1", "type": "assistant", "time": {"created": 2},
               "content": [{"type": "text", "text": "hi"}]}),
    ];
    let mut entries = opencode2::entries(&messages, 1, &Known::default()).unwrap();
    number(0, &mut entries);
    entries
}

fn opus_rules() -> cortexkit_role_compaction::rules::ProviderRules {
    rules(&ModelRef::new("anthropic", "claude-opus-5-5"))
}

/// The module the daemon attested for the route these calls come on.
const COMPACTION_PROVIDER: &str = "magic-context";

fn drop_question(version: u64) -> View {
    View::seal(
        version,
        vec![Edit::new(
            version,
            EditOp::Drop {
                mid: "u1".into(),
                part: None,
            },
        )],
    )
}

/// A provider's `session.entries` read that asks for every entry gets one page of at
/// most the entries Setup stated, with where to continue, and reaches the end by reading
/// on from there. A read naming messages is answered whole.
#[test]
fn a_read_after_an_ordinal_is_served_a_page_at_a_time() {
    use crate::neutral::read::PAGE_MAX_ENTRIES;
    let first = entries().remove(0);
    let many: Vec<Entry> = (1..=PAGE_MAX_ENTRIES + 5)
        .map(|ordinal| {
            let mut entry = first.clone();
            entry.ordinal = ordinal;
            entry.mid = format!("u{ordinal}");
            entry
        })
        .collect();
    let rules = opus_rules();
    let read = |select: serde_json::Value| {
        serve(
            COMPACTION_PROVIDER,
            "session.entries",
            json!({"select": select, "detail": "compact"}),
            &many,
            None,
            &rules,
            cortexkit_compaction_view::rules::Floor::none(),
            None,
            &mut Stored::default(),
            None,
        )
        .unwrap()
        .expect("the whole transcript answers")
        .answer
    };
    let page = read(json!({"by": "after"}));
    assert_eq!(
        page["entries"].as_array().unwrap().len() as u64,
        PAGE_MAX_ENTRIES
    );
    assert_eq!(page["next_after"], PAGE_MAX_ENTRIES);
    let rest = read(json!({"by": "after", "after_ordinal": page["next_after"]}));
    assert_eq!(rest["entries"].as_array().unwrap().len(), 5);
    assert!(rest.get("next_after").is_none(), "{rest}");
    // Asking for more than a page changes nothing.
    let greedy = read(json!({"by": "after", "limit": 100_000}));
    assert_eq!(greedy["next_after"], PAGE_MAX_ENTRIES);

    let mids: Vec<String> = (1..=PAGE_MAX_ENTRIES + 5)
        .map(|n| format!("u{n}"))
        .collect();
    let named = read(json!({"by": "mids", "mids": mids}));
    assert_eq!(
        named["entries"].as_array().unwrap().len() as u64,
        PAGE_MAX_ENTRIES + 5
    );
}

#[test]
fn an_accepted_view_waits_for_the_next_step_and_a_refused_one_changes_nothing() {
    let mut stored = Stored::default();
    let rules = opus_rules();
    let call = |stored: &mut Stored, view: &View| {
        serve(
            COMPACTION_PROVIDER,
            "session.apply_view",
            json!({"view": view}),
            &entries(),
            None,
            &rules,
            cortexkit_compaction_view::rules::Floor::none(),
            None,
            stored,
            None,
        )
        .unwrap()
        .expect("the whole transcript answers")
    };
    let accepted = call(&mut stored, &drop_question(2));
    assert_eq!(
        accepted,
        Served {
            answer: json!({"answer": "accepted"}),
            changed: true,
            refused_view: None,
        }
    );
    assert_eq!(stored.views.pending, Some(drop_question(2)));
    assert_eq!(
        stored.views.applied, None,
        "it applies from the next step boundary"
    );

    let before = stored.clone();
    let stale = call(&mut stored, &drop_question(2));
    assert_eq!(stale.answer["answer"], "refused");
    assert_eq!(stale.answer["refusal"]["code"], "stale_version");
    assert!(!stale.changed);
    // The refusal goes back to the provider and is also reported for the runner's log,
    // with which checksum members the view carried.
    let reported = stale.refused_view.expect("a refused view is reported");
    assert_eq!(
        (
            reported.version,
            reported.built_through,
            reported.new_signed
        ),
        (2, false, false)
    );
    assert!(matches!(
        reported.refusal,
        cortexkit_role_compaction::view::ViewRefusal::StaleVersion { version: 2, .. }
    ));
    let mut forged = View::seal_with_policy(3, Vec::new(), Some("q".into()), None);
    forged.built_through = None;
    let bad = call(&mut stored, &forged)
        .refused_view
        .expect("a refused view is reported");
    assert_eq!(
        bad.refusal,
        cortexkit_role_compaction::view::ViewRefusal::BadChecksum
    );
    assert!(
        !bad.built_through,
        "the member dropped after sealing is reported absent"
    );
    let unknown = View::seal(
        3,
        vec![Edit::new(
            3,
            EditOp::Drop {
                mid: "gone".into(),
                part: None,
            },
        )],
    );
    let refused = call(&mut stored, &unknown);
    assert_eq!(refused.answer["refusal"]["code"], "unknown_message");
    assert_eq!(stored, before, "a refused view changes nothing");
}

#[test]
fn the_applied_view_and_entries_are_read_back() {
    let mut stored = Stored::default();
    std::sync::Arc::make_mut(&mut stored.views).applied = Some(drop_question(1));
    let rules = opus_rules();
    let applied = serve(
        COMPACTION_PROVIDER,
        "session.applied_view",
        json!({}),
        &[],
        None,
        &rules,
        cortexkit_compaction_view::rules::Floor::none(),
        None,
        &mut stored,
        None,
    )
    .unwrap()
    .unwrap();
    assert_eq!(applied.answer, json!({"view": drop_question(1)}));

    let page = serve(
        COMPACTION_PROVIDER,
        "session.entries",
        json!({"select": {"by": "after"}, "detail": "full"}),
        &entries(),
        None,
        &rules,
        cortexkit_compaction_view::rules::Floor::none(),
        None,
        &mut stored,
        None,
    )
    .unwrap()
    .unwrap();
    assert_eq!(page.answer["entries"].as_array().unwrap().len(), 2);
    assert_eq!(page.answer["head"]["newest"]["mid"], "a1");
    assert_eq!(page.answer["head"]["applied_view"]["version"], 1);
}

/// `session.applied_view` names the module whose `session.apply_view` handed over the view
/// it answers (`applied_by`, W5.6), the module the daemon attested for that call, so a
/// provider can tell its own views from another module's. A view applied by a build that
/// didn't record it answers without one, and so does the session with no view.
#[test]
fn the_applied_view_is_read_back_with_the_module_that_handed_it_over() {
    let mut stored = Stored::default();
    let rules = opus_rules();
    let call = |stored: &mut Stored, method: &str, params: serde_json::Value| {
        serve(
            COMPACTION_PROVIDER,
            method,
            params,
            &entries(),
            None,
            &rules,
            cortexkit_compaction_view::rules::Floor::none(),
            None,
            stored,
            None,
        )
        .unwrap()
        .expect("the whole transcript answers")
        .answer
    };
    assert_eq!(
        call(&mut stored, "session.applied_view", json!({})),
        json!({})
    );
    let accepted = call(
        &mut stored,
        "session.apply_view",
        json!({"view": drop_question(2)}),
    );
    assert_eq!(accepted["answer"], "accepted");
    assert_eq!(
        call(&mut stored, "session.applied_view", json!({})),
        json!({}),
        "a pending view isn't applied yet"
    );
    assert_eq!(
        std::sync::Arc::make_mut(&mut stored.views).at_step_boundary(
            &entries(),
            None,
            &rules,
            cortexkit_compaction_view::rules::Floor::none()
        ),
        None
    );
    assert_eq!(
        call(&mut stored, "session.applied_view", json!({})),
        json!({"view": drop_question(2), "applied_by": COMPACTION_PROVIDER})
    );

    // The module is kept with the session's views, which an older build reads without it.
    let saved = serde_json::to_value(&stored.views).unwrap();
    assert_eq!(saved["applied_by"], COMPACTION_PROVIDER);
    let read: crate::neutral::views::Views = serde_json::from_value(saved).unwrap();
    assert_eq!(read, *stored.views);
    let mut older = stored.clone();
    older.views =
        std::sync::Arc::new(serde_json::from_value(json!({"applied": drop_question(2)})).unwrap());
    assert_eq!(
        call(&mut older, "session.applied_view", json!({})),
        json!({"view": drop_question(2)})
    );
}

/// A window (the entries after a cut) answers a read inside it; a read reaching before
/// it, and a view naming a message before it, answer nothing, and change nothing, so the
/// caller asks again with the whole transcript.
#[test]
fn a_window_answers_only_what_lies_inside_it() {
    let mut stored = Stored::default();
    let rules = opus_rules();
    let all = entries();
    let window = &all[1..];
    let base = WindowBase {
        through: "u1".into(),
        ordinal: 1,
        checkpoint: all[0].parts[0].tag.unwrap(),
    };
    let read = |select: serde_json::Value, stored: &mut Stored| {
        serve(
            COMPACTION_PROVIDER,
            "session.entries",
            json!({"select": select, "detail": "full"}),
            window,
            Some(&base),
            &rules,
            cortexkit_compaction_view::rules::Floor::none(),
            None,
            stored,
            None,
        )
        .unwrap()
    };
    let inside = read(json!({"by": "after", "after_ordinal": 1}), &mut stored).unwrap();
    assert_eq!(inside.answer["entries"][0]["mid"], "a1");
    assert!(
        read(json!({"by": "after"}), &mut stored).is_none(),
        "a read from the start"
    );
    assert!(read(json!({"by": "mids", "mids": ["u1"]}), &mut stored).is_none());
    assert!(read(json!({"by": "mids", "mids": ["a1"]}), &mut stored).is_some());

    let before = stored.clone();
    let outside = serve(
        COMPACTION_PROVIDER,
        "session.apply_view",
        json!({"view": drop_question(2)}),
        window,
        Some(&base),
        &rules,
        cortexkit_compaction_view::rules::Floor::none(),
        None,
        &mut stored,
        None,
    )
    .unwrap();
    assert!(outside.is_none(), "a view naming u1, before the window");
    assert_eq!(stored, before);
}

#[test]
fn bad_requests_and_unknown_methods_are_refused_by_name() {
    let mut stored = Stored::default();
    let rules = opus_rules();
    let bad = serve(
        COMPACTION_PROVIDER,
        "session.entries",
        json!({"detail": "full"}),
        &entries(),
        None,
        &rules,
        cortexkit_compaction_view::rules::Floor::none(),
        None,
        &mut stored,
        None,
    )
    .unwrap_err();
    assert_eq!(bad.code, codes::INVALID_PARAMS);
    let unknown = serve(
        COMPACTION_PROVIDER,
        "session.read",
        json!({}),
        &entries(),
        None,
        &rules,
        cortexkit_compaction_view::rules::Floor::none(),
        None,
        &mut stored,
        None,
    )
    .unwrap_err();
    assert_eq!(unknown.code, codes::UNKNOWN_METHOD);
}

fn read_of(select: Select) -> ReadRequest {
    ReadRequest::new(select, Detail::Full)
}

#[test]
fn reading_after_the_maximum_ordinal_needs_nothing_before_the_window() {
    let base = WindowBase {
        through: "a1".into(),
        ordinal: u64::MAX,
        checkpoint: 2,
    };
    let page = read_of(Select::After {
        after_ordinal: Some(u64::MAX),
        limit: Some(1),
    });
    assert_eq!(before_window(&page, &[], &base), None);
}

/// A read the window can't answer needs from before the cut only what the window lacks:
/// the messages it doesn't hold, the numbers at or below the cut's checkpoint, or the
/// entries from a page's first on.
#[test]
fn a_read_needs_from_before_the_window_only_what_the_window_lacks() {
    let all = entries();
    let window = &all[1..];
    let base = WindowBase {
        through: "u1".into(),
        ordinal: 1,
        checkpoint: all[0].parts[0].tag.unwrap(),
    };
    let mids = read_of(Select::Mids {
        mids: vec!["u1".into(), "a1".into(), "u1".into(), "gone".into()],
    });
    assert_eq!(
        before_window(&mids, window, &base),
        Some(Before::Mids(vec!["u1".into(), "gone".into()]))
    );
    let tags = read_of(Select::Tags {
        tags: vec![base.checkpoint + 1, base.checkpoint, base.checkpoint],
    });
    assert_eq!(
        before_window(&tags, window, &base),
        Some(Before::Tags(vec![base.checkpoint]))
    );
    let page = |after_ordinal, limit| {
        read_of(Select::After {
            after_ordinal,
            limit,
        })
    };
    assert_eq!(
        before_window(&page(None, Some(3)), window, &base),
        Some(Before::From(1))
    );
    assert_eq!(
        before_window(&page(Some(0), None).with_max_bytes(10_000), window, &base),
        Some(Before::From(1))
    );
    assert_eq!(
        before_window(&page(None, None), window, &base),
        Some(Before::From(1)),
        "a read with nothing to stop at needs everything up to the cut"
    );
    assert_eq!(
        before_window(&page(Some(base.ordinal - 1), None), window, &base),
        Some(Before::From(base.ordinal)),
        "a read of the cut's entry and the window after it needs that one entry"
    );
}

/// A page is known once the entries read fill it before their last; until then, the
/// entries after them could still join it.
#[test]
fn a_page_ends_within_the_entries_read_only_once_it_is_full_before_their_last() {
    let all = entries();
    let one = read_of(Select::After {
        after_ordinal: None,
        limit: Some(1),
    });
    assert!(page_ends_within(&one, &all));
    assert!(
        !page_ends_within(&one, &all[..1]),
        "a page of one, with nothing read after it, may yet say where to continue"
    );
    let two = read_of(Select::After {
        after_ordinal: None,
        limit: Some(2),
    });
    assert!(!page_ends_within(&two, &all));
}

/// A log line names a call's selector and its size, never what it names.
#[test]
fn a_selection_names_the_selector_and_its_size() {
    let read = |select: serde_json::Value| {
        selection(
            "session.entries",
            &json!({"select": select, "detail": "full"}),
        )
    };
    assert_eq!(
        read(json!({"by": "mids", "mids": ["u1", "a1"]})),
        Selection {
            kind: "mids",
            named: Some(2),
            after_ordinal: None,
            limit: None
        }
    );
    assert_eq!(
        read(json!({"by": "after", "after_ordinal": 4, "limit": 10})),
        Selection {
            kind: "after",
            named: None,
            after_ordinal: Some(4),
            limit: Some(10)
        }
    );
    let tags = serde_json::to_value(read_of(Select::Tags {
        tags: vec![1, 2, 3],
    }))
    .unwrap();
    assert_eq!(selection("session.entries", &tags).kind, "tags");
    assert_eq!(selection("session.entries", &tags).named, Some(3));
    assert_eq!(selection("session.apply_view", &json!({})).kind, "view");
    assert_eq!(selection("session.entries", &json!({})).kind, "other");
}
