use cortexkit_role_compaction::part::PartBody;
use cortexkit_role_compaction::read::{Detail, Entry, ReadRequest, Select};
use cortexkit_role_compaction::setup::ModelRef;
use cortexkit_role_compaction::view::AppliedView;
use serde_json::json;

use super::read;
use crate::neutral::counts::{carries_counts, Cache};
use crate::neutral::{number, opencode2, Known};

fn entries() -> Vec<Entry> {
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
    let mut entries = opencode2::entries(&messages, 1, &Known::default()).unwrap();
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
    );
    assert_eq!((end.entries.len(), end.next_after), (2, None));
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
        let page = read(&entries, None, &all(detail), Some(&counting));
        assert!(page.entries.iter().all(carries_counts), "{page:?}");
        let sent = serde_json::to_value(&page).unwrap();
        assert_eq!(sent["token_family"], "claude-v5/1", "{sent}");
        assert_eq!(sent["token_family_exact"], true, "{sent}");
    }
    let uncounted = read(&entries, None, &all(Detail::Full), None);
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
    );
    assert_eq!((empty.token_family, empty.token_family_exact), (None, None));
}
