use cortexkit_role_compaction::part::PartBody;
use cortexkit_role_compaction::read::{Detail, Entry, ReadRequest, Select, SpeaksFor};
use cortexkit_role_compaction::setup::ModelRef;
use cortexkit_role_compaction::view::AppliedView;
use serde_json::json;

use super::{read, within_page_limits, PAGE_MAX_BYTES, PAGE_MAX_ENTRIES};
use crate::neutral::counts::{carries_counts, Cache};
use crate::neutral::{number, opencode2, Known};

fn entries() -> Vec<Entry> {
    entries_with(&Known::default())
}

/// [`entries`], mapped with what the runner knows of their messages.
fn entries_with(known: &Known) -> Vec<Entry> {
    let messages: Vec<_> = (1..=4)
        .flat_map(|n| {
            [
                json!({"id": format!("u{n}"), "type": "user", "time": {"created": n * 2},
                       "text": "x".repeat(200)}),
                json!({"id": format!("a{n}"), "type": "assistant", "time": {"created": n * 2 + 1},
                       "content": [{"type": "reasoning", "text": "thinking"},
                                   {"type": "tool", "id": format!("c{n}"), "name": "bash",
                                    "state": {"status": "completed", "input": {},
                                              "content": [{"type": "text", "text": "y".repeat(200)}]}}]}),
            ]
        })
        .collect();
    let mut entries = opencode2::entries(&messages, 1, known).unwrap();
    number(0, &mut entries);
    entries
}

fn request(select: Select, detail: Detail, max_bytes: Option<u64>) -> ReadRequest {
    let request = ReadRequest::new(select, detail);
    match max_bytes {
        Some(max) => request.with_max_bytes(max),
        None => request,
    }
}

#[test]
fn a_page_after_an_ordinal_stops_within_its_budget_and_says_where_to_continue() {
    let entries = entries();
    let one = serde_json::to_vec(&entries[1]).unwrap().len() as u64;
    let page = read(
        &entries,
        None,
        &request(
            Select::After {
                after_ordinal: Some(1),
                limit: None,
            },
            Detail::Full,
            Some(one * 2),
        ),
        None,
        false,
    );
    let ordinals: Vec<u64> = page.entries.iter().map(|entry| entry.ordinal).collect();
    assert_eq!(ordinals, [2, 3], "the third would go past the budget");
    assert_eq!(page.next_after, Some(3));
    let newest = page.head.newest.unwrap();
    assert_eq!((newest.ordinal, newest.mid.as_str()), (8, "a4"));

    let tiny = read(
        &entries,
        None,
        &request(
            Select::After {
                after_ordinal: None,
                limit: Some(10),
            },
            Detail::Full,
            Some(1),
        ),
        None,
        false,
    );
    assert_eq!(
        tiny.entries.len(),
        1,
        "a page always holds one entry when one matches"
    );
    let end = read(
        &entries,
        None,
        &request(
            Select::After {
                after_ordinal: Some(6),
                limit: None,
            },
            Detail::Full,
            None,
        ),
        None,
        false,
    );
    assert_eq!((end.entries.len(), end.next_after), (2, None));
}

/// A read `after` an ordinal gets the runner's page ceilings whatever it asks for, and
/// keeps a smaller count or size of its own. A named read is left as it is.
#[test]
fn an_after_read_gets_the_page_ceilings_and_keeps_its_own_smaller_bounds() {
    let after = |limit, max_bytes| {
        let asked = request(
            Select::After {
                after_ordinal: Some(3),
                limit,
            },
            Detail::Compact,
            max_bytes,
        );
        let bounded = within_page_limits(asked);
        match bounded.select {
            Select::After {
                after_ordinal,
                limit,
            } => (after_ordinal, limit, bounded.max_bytes),
            other => panic!("the selector changed: {other:?}"),
        }
    };
    let ceilings = (Some(3), Some(PAGE_MAX_ENTRIES), Some(PAGE_MAX_BYTES));
    assert_eq!(after(None, None), ceilings, "a read that asks for no bound");
    assert_eq!(
        after(Some(100_000), Some(64 << 20)),
        ceilings,
        "a read that asks for more"
    );
    assert_eq!(
        after(Some(7), Some(900)),
        (Some(3), Some(7), Some(900)),
        "a read that asks for less"
    );

    let named = request(
        Select::Mids {
            mids: vec!["u1".into(), "a4".into()],
        },
        Detail::Full,
        None,
    );
    assert_eq!(within_page_limits(named.clone()), named);

    // A bounded read with no bound of its own still ends at the entry ceiling and says
    // where to continue, over more entries than one page holds.
    let first = entries().remove(0);
    let many: Vec<Entry> = (0..PAGE_MAX_ENTRIES + 3)
        .map(|n| {
            let mut entry = first.clone();
            entry.ordinal = n + 1;
            entry.mid = format!("u{}", n + 1);
            entry
        })
        .collect();
    let all = request(
        Select::After {
            after_ordinal: None,
            limit: None,
        },
        Detail::Compact,
        None,
    );
    let page = read(&many, None, &within_page_limits(all), None, false);
    assert_eq!(page.entries.len() as u64, PAGE_MAX_ENTRIES);
    assert_eq!(page.next_after, Some(PAGE_MAX_ENTRIES));
}

#[test]
fn compact_parts_leave_out_tool_output_and_reasoning_and_keep_their_checksums() {
    let entries = entries();
    let page = read(
        &entries,
        None,
        &request(
            Select::Mids {
                mids: vec!["a2".into(), "gone".into()],
            },
            Detail::Compact,
            None,
        ),
        None,
        false,
    );
    assert_eq!(page.entries.len(), 1);
    let compact = &page.entries[0];
    match (&compact.parts[0].body, &compact.parts[1].body) {
        (PartBody::Reasoning { text, .. }, PartBody::Tool(tool)) => {
            assert_eq!(*text, None);
            assert_eq!(tool.output, None);
            assert_eq!(tool.output_bytes, Some(200));
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(compact.parts[1].digest, entries[3].parts[1].digest);
    assert_eq!(compact.digest, entries[3].digest);
}

#[test]
fn a_read_by_tags_finds_the_messages_holding_them_and_the_head_names_the_view() {
    let entries = entries();
    let applied = AppliedView::new(4, "c");
    let page = read(
        &entries,
        Some(applied.clone()),
        &request(
            Select::Tags {
                tags: vec![4, 1, 99],
            },
            Detail::Full,
            None,
        ),
        None,
        false,
    );
    let mids: Vec<&str> = page
        .entries
        .iter()
        .map(|entry| entry.mid.as_str())
        .collect();
    assert_eq!(mids, ["u1", "a2"], "in transcript order");
    assert_eq!(page.head.applied_view, Some(applied));
}

/// A reader drops counts that come without their family, so a page carrying any names
/// it, in full and in compact form; a page carrying none names none.
#[test]
fn a_page_carrying_counts_names_their_family() {
    let entries = entries();
    let cache = Cache::default();
    let counting = cache.counting(&ModelRef::new("anthropic", "claude-opus-5-5"));
    let all = |detail| {
        request(
            Select::After {
                after_ordinal: None,
                limit: None,
            },
            detail,
            None,
        )
    };
    for detail in [Detail::Full, Detail::Compact] {
        let page = read(&entries, None, &all(detail), Some(&counting), false);
        assert!(page.entries.iter().all(carries_counts), "{page:?}");
        let sent = serde_json::to_value(&page).unwrap();
        assert_eq!(sent["token_family"], "claude-v5/1", "{sent}");
        assert_eq!(sent["token_family_exact"], true, "{sent}");
    }
    let uncounted = read(&entries, None, &all(Detail::Full), None, false);
    assert_eq!(uncounted.token_family, None);
    let empty = read(
        &entries,
        None,
        &request(
            Select::Mids {
                mids: vec!["gone".into()],
            },
            Detail::Full,
            None,
        ),
        Some(&counting),
        false,
    );
    assert_eq!((empty.token_family, empty.token_family_exact), (None, None));
}

/// A message a send marked as an agent's words is served with that agent, its name
/// included, only to a provider that declared `compaction-entry-speaks-for/v1` at its last
/// Setup. To any other provider the page is byte for byte the page of the same messages
/// mapped with no mark, in full and compact form, a size-bounded page's cut included. The
/// mark is in no checksum, so the entry's digest is the unmarked entry's either way.
#[test]
fn a_page_names_the_agent_a_message_speaks_for_only_to_a_provider_that_declared_it() {
    let plain = entries();
    let mut known = Known::default();
    known
        .speaks_for
        .insert("u2".into(), SpeaksFor::new("agent-a").with_name("Ada"));
    let marked = entries_with(&known);
    assert_eq!(marked[2].mid, "u2");
    let one = serde_json::to_vec(&plain[1]).unwrap().len() as u64;
    let all = |detail, max_bytes| {
        request(
            Select::After {
                after_ordinal: None,
                limit: None,
            },
            detail,
            max_bytes,
        )
    };
    for detail in [Detail::Full, Detail::Compact] {
        let declared =
            serde_json::to_value(read(&marked, None, &all(detail, None), None, true)).unwrap();
        let served: Vec<_> = declared["entries"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|entry| entry.get("speaks_for").is_some())
            .collect();
        assert_eq!(served.len(), 1, "{declared}");
        assert_eq!(served[0]["mid"], "u2", "{declared}");
        assert_eq!(
            served[0]["speaks_for"],
            json!({"agent_id": "agent-a", "name": "Ada"}),
            "{declared}"
        );
        assert_eq!(served[0]["digest"], json!(plain[2].digest), "{declared}");
        for max_bytes in [None, Some(one * 2)] {
            let request = all(detail, max_bytes);
            assert_eq!(
                serde_json::to_vec(&read(&marked, None, &request, None, false)).unwrap(),
                serde_json::to_vec(&read(&plain, None, &request, None, false)).unwrap(),
                "{detail:?} {max_bytes:?}"
            );
        }
    }
}
