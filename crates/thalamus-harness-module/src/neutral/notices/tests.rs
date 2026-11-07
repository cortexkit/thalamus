use cortexkit_role_compaction::notice::{Conditions, Event, NoticeAnswer};
use cortexkit_role_compaction::read::Entry;
use cortexkit_role_compaction::rules::{EditCost, ProviderRules, SignedParts};
use cortexkit_role_compaction::setup::ModelRef;
use cortexkit_role_compaction::view::ViewRefusal;
use serde_json::json;

use super::{After, Outbox};
use crate::neutral::{number, opencode2, Known};

fn conditions() -> Conditions {
    Conditions::new(
        ModelRef::new("anthropic", "claude-opus-5-5"),
        1_000_000,
        32_000,
        ProviderRules::new(SignedParts::Bound, EditCost::Suffix),
    )
}

fn entries(count: u64, last_output: &str) -> Vec<Entry> {
    let messages: Vec<_> = (1..=count)
        .map(|n| {
            let output = if n == count {
                last_output.to_owned()
            } else {
                "x".into()
            };
            json!({"id": format!("m{n}"), "type": "assistant", "time": {"created": n},
                   "content": [{"type": "tool", "id": format!("c{n}"), "name": "bash",
                                "state": {"status": "completed", "input": {},
                                          "content": [{"type": "text", "text": output}]}}]})
        })
        .collect();
    let mut entries = opencode2::entries(&messages, 1, &Known::default()).unwrap();
    number(0, &mut entries);
    entries
}

fn ordinals(notice: &cortexkit_role_compaction::notice::NoticeRequest) -> Vec<u64> {
    notice.entries.iter().map(|entry| entry.ordinal).collect()
}

#[test]
fn changes_while_a_notice_is_unanswered_go_into_the_next_one() {
    let mut outbox = Outbox::default();
    outbox.wrote();
    let first = outbox.next(&entries(2, "x"), None, conditions()).unwrap();
    assert_eq!((first.seq, ordinals(&first)), (1, vec![1, 2]));
    // Two more writes while the first is unanswered: nothing goes out yet.
    outbox.wrote();
    assert!(outbox.next(&entries(3, "x"), None, conditions()).is_none());
    outbox.wrote();
    assert!(outbox.next(&entries(4, "x"), None, conditions()).is_none());
    assert_eq!(
        outbox.answered(Some(NoticeAnswer::Received)),
        After::SendNext
    );
    let second = outbox.next(&entries(4, "x"), None, conditions()).unwrap();
    assert_eq!(
        (second.seq, ordinals(&second)),
        (2, vec![3, 4]),
        "both writes, in one notice"
    );
    assert_eq!(outbox.answered(Some(NoticeAnswer::Received)), After::Idle);
    assert!(
        outbox.next(&entries(4, "x"), None, conditions()).is_none(),
        "nothing changed"
    );
}

#[test]
fn the_newest_entry_is_sent_again_when_it_changed_and_entries_are_compact() {
    let mut outbox = Outbox::default();
    outbox.wrote();
    outbox
        .next(&entries(2, "running"), None, conditions())
        .unwrap();
    outbox.answered(Some(NoticeAnswer::Received));
    outbox.wrote();
    let again = outbox
        .next(&entries(2, "finished"), None, conditions())
        .unwrap();
    assert_eq!(ordinals(&again), [2]);
    match &again.entries[0].parts[0].body {
        cortexkit_role_compaction::part::PartBody::Tool(tool) => {
            assert_eq!((tool.output.as_deref(), tool.output_bytes), (None, Some(8)));
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_revert_is_reported_once_and_its_entries_sent_again() {
    let mut outbox = Outbox::default();
    outbox.wrote();
    outbox.next(&entries(4, "a"), None, conditions()).unwrap();
    outbox.answered(Some(NoticeAnswer::Received));
    outbox.changed_from(3);
    let notice = outbox.next(&entries(3, "b"), None, conditions()).unwrap();
    assert_eq!(
        notice.events,
        [Event::TranscriptChanged { from_ordinal: 3 }]
    );
    assert_eq!(ordinals(&notice), [3]);
    assert_eq!(notice.newest.as_ref().map(|newest| newest.ordinal), Some(3));
}

/// A revert that empties the transcript is still reported, with no `newest`.
#[test]
fn a_revert_to_an_empty_transcript_still_sends_its_notice() {
    let mut outbox = Outbox::default();
    outbox.wrote();
    outbox.next(&entries(2, "a"), None, conditions()).unwrap();
    outbox.answered(Some(NoticeAnswer::Received));
    outbox.changed_from(1);
    let notice = outbox.next(&[], None, conditions()).unwrap();
    assert_eq!(notice.newest, None);
    assert_eq!(
        notice.events,
        [Event::TranscriptChanged { from_ordinal: 1 }]
    );
    assert!(notice.entries.is_empty());
}

#[test]
fn events_a_failed_or_lost_notice_carried_go_with_the_next_one_without_a_retry_loop() {
    let refused = Event::ViewRefused {
        version: 2,
        refusal: ViewRefusal::BadSince,
    };
    let mut outbox = Outbox::default();
    outbox.event(refused.clone());
    let first = outbox.next(&entries(1, "a"), None, conditions()).unwrap();
    assert_eq!(first.events, std::slice::from_ref(&refused));
    assert_eq!(
        outbox.answered(None),
        After::Idle,
        "a failed call isn't retried at once"
    );
    outbox.event(Event::MarkerWritten { version: 3 });
    let next = outbox.next(&entries(1, "a"), None, conditions()).unwrap();
    assert_eq!(next.events, [refused, Event::MarkerWritten { version: 3 }]);
    assert_eq!(next.seq, 2);
    assert_eq!(
        outbox.answered(Some(NoticeAnswer::SetupRequired)),
        After::Setup
    );
    assert_eq!(outbox.events.len(), 2, "kept for the notice after Setup");
}

#[test]
fn entries_a_failed_or_unknown_notice_carried_go_with_the_next_one() {
    for setup_required in [false, true] {
        let answer = || setup_required.then_some(NoticeAnswer::SetupRequired);
        let mut outbox = Outbox::default();
        outbox.wrote();
        let first = outbox.next(&entries(5, "x"), None, conditions()).unwrap();
        assert_eq!(ordinals(&first), vec![1, 2, 3, 4, 5]);
        assert_eq!(outbox.answered(Some(NoticeAnswer::Received)), After::Idle);
        // Entries 6 to 8 go out, and the notice fails or isn't taken.
        outbox.wrote();
        let lost = outbox.next(&entries(8, "x"), None, conditions()).unwrap();
        assert_eq!(ordinals(&lost), vec![6, 7, 8]);
        outbox.answered(answer());
        assert!(
            outbox.dirty,
            "a notice that wasn't received leaves the outbox owing it"
        );
        // The next notice carries them again, with what was written since.
        let next = outbox.next(&entries(9, "x"), None, conditions()).unwrap();
        assert_eq!(
            ordinals(&next),
            vec![6, 7, 8, 9],
            "setup_required: {setup_required}"
        );
        assert_eq!(outbox.answered(Some(NoticeAnswer::Received)), After::Idle);
        outbox.wrote();
        let after = outbox.next(&entries(10, "x"), None, conditions()).unwrap();
        assert_eq!(ordinals(&after), vec![10]);
    }
}

#[test]
fn a_revert_reported_by_a_lost_notice_is_reported_again() {
    let mut outbox = Outbox::default();
    outbox.wrote();
    outbox.next(&entries(5, "x"), None, conditions()).unwrap();
    outbox.answered(Some(NoticeAnswer::Received));
    outbox.changed_from(3);
    let lost = outbox.next(&entries(4, "x"), None, conditions()).unwrap();
    assert_eq!(
        lost.events,
        vec![Event::TranscriptChanged { from_ordinal: 3 }]
    );
    outbox.answered(None);
    let again = outbox.next(&entries(4, "x"), None, conditions()).unwrap();
    assert_eq!(
        again.events,
        vec![Event::TranscriptChanged { from_ordinal: 3 }]
    );
    assert_eq!(ordinals(&again), vec![3, 4]);
}
