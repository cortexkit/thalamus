use cortexkit_role_compaction::notice::{
    Conditions, Event, NoticeAnswer, NoticeRequest, ENTRIES_BUDGET_BYTES,
};
use cortexkit_role_compaction::part::{PartBody, ToolStatus};
use cortexkit_role_compaction::read::{Cursor, Entry, SpeaksFor};
use cortexkit_role_compaction::rules::{EditCost, ProviderRules, SignedParts};
use cortexkit_role_compaction::setup::ModelRef;
use cortexkit_role_compaction::tokens::SurfaceTokens;
use cortexkit_role_compaction::view::ViewRefusal;
use serde_json::json;

use super::{After, Named, Outbox};
use crate::neutral::counts::{carries_counts, Cache, Counting};
use crate::neutral::{compact, number, opencode2, Known};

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

thread_local! {
    static WORK: std::cell::Cell<(usize, usize)> = const { std::cell::Cell::new((0, 0)) };
}

pub(super) fn inspected(entries: usize) {
    WORK.with(|work| {
        let (visited, serialized) = work.get();
        work.set((visited + entries, serialized));
    });
}

pub(super) fn serialized(entries: usize) {
    WORK.with(|work| {
        let (visited, serialized) = work.get();
        work.set((visited, serialized + entries));
    });
}

#[test]
fn a_one_entry_notice_seeks_the_suffix_and_only_sizes_that_entry() {
    let entries = entries(4096, "x");
    let mut outbox = Outbox::default();
    outbox.set_up(Named::of(&entries[..4095]));
    WORK.with(|work| work.set((0, 0)));
    let notice = outbox
        .next(&entries, None, conditions(), None, false)
        .unwrap();
    assert_eq!(ordinals(&notice), [4096]);
    let (inspected, serialized) = WORK.with(std::cell::Cell::get);
    assert!(
        inspected <= 32 && serialized == 1,
        "one new entry inspected {inspected} entries and serialized {serialized}"
    );
}

#[test]
fn redundant_writes_after_receipt_do_not_send_another_notice() {
    let entries = entries(2, "x");
    let mut outbox = Outbox::default();
    outbox.wrote();
    outbox
        .next(&entries, None, conditions(), None, false)
        .unwrap();
    // A batch may finish while the provider is answering the previous notice.
    outbox.wrote();
    assert_eq!(
        outbox.answered(Some(NoticeAnswer::Received)),
        After::SendNext
    );
    // Session notice state is loaded again for each attempt.
    let mut outbox: Outbox = serde_json::from_value(serde_json::to_value(outbox).unwrap()).unwrap();
    for _ in 0..80 {
        outbox.wrote();
        assert!(
            outbox
                .next(&entries, None, conditions(), None, false)
                .is_none(),
            "a write signal with no changed content must not send another notice"
        );
        assert!(!outbox.dirty);
    }
    assert_eq!(outbox.seq, 1);
}

#[test]
fn conditions_only_changes_send_until_received() {
    let entries = entries(2, "x");
    let mut outbox = Outbox::default();
    outbox.wrote();
    outbox
        .next(&entries, None, conditions(), None, false)
        .unwrap();
    outbox.answered(Some(NoticeAnswer::Received));
    for conditions in [
        conditions().with_last_prompt_tokens(1234),
        conditions()
            .with_last_prompt_tokens(1234)
            .with_last_prompt_view(0),
        conditions()
            .with_last_prompt_tokens(1234)
            .with_last_prompt_view(0)
            .with_notes_tokens(SurfaceTokens::new(42, false), true),
    ] {
        for answer in [None, Some(NoticeAnswer::Received)] {
            outbox.wrote();
            let notice = outbox
                .next(&entries, None, conditions.clone(), None, false)
                .expect("changed conditions must reach the provider without new entries");
            assert!(notice.entries.is_empty());
            assert!(notice.events.is_empty());
            assert_eq!(notice.conditions, conditions);
            outbox.answered(answer);
        }
        outbox.wrote();
        assert!(outbox
            .next(&entries, None, conditions, None, false)
            .is_none());
    }
}

#[test]
fn a_repeated_event_is_not_a_redundant_write() {
    let entries = entries(1, "x");
    let mut outbox = Outbox::default();
    for seq in 1..=2 {
        outbox.event(Event::MarkerWritten { version: 1 });
        let notice = outbox
            .next(&entries, None, conditions(), None, false)
            .unwrap();
        assert_eq!(notice.seq, seq);
        assert_eq!(notice.events, [Event::MarkerWritten { version: 1 }]);
        outbox.answered(Some(NoticeAnswer::Received));
    }
}

#[test]
fn setup_resends_even_an_empty_transcript_with_unchanged_conditions() {
    let mut outbox = Outbox::default();
    for _ in 0..2 {
        outbox.set_up(Named::of(&[]));
        outbox.next(&[], None, conditions(), None, false).unwrap();
        outbox.answered(Some(NoticeAnswer::Received));
    }
}

#[test]
fn a_new_setup_restarts_the_wire_notice_count() {
    let mut outbox = Outbox::default();
    outbox.set_up(Named::of(&[]));
    let mut observed = Vec::new();
    for count in [1, 2, 3] {
        if count == 3 {
            // The answer to notice 2 can still be in flight when the session sets up again.
            outbox.set_up(Named::of(&entries(2, "x")));
            assert_ne!(
                outbox.answered(Some(NoticeAnswer::SetupRequired)),
                After::Setup
            );
        }
        outbox.wrote();
        let notice = outbox
            .next(&entries(count, "x"), None, conditions(), None, false)
            .unwrap();
        observed.push(serde_json::to_value(notice).unwrap()["seq"].clone());
        if count == 1 {
            outbox.answered(Some(NoticeAnswer::Received));
        }
    }
    assert_eq!(observed, [1, 2, 1].map(serde_json::Value::from));
}

/// The first notice after a Setup is a delta (contract N6): the provider read the
/// session's entries when it was set up, so the notice carries the conditions and only
/// the entries newer than the one Setup named.
#[test]
fn the_first_notice_after_setup_carries_only_entries_newer_than_the_one_setup_named() {
    // Nothing new since Setup: the notice still goes, for its conditions, with no entry.
    let mut outbox = Outbox::default();
    outbox.set_up(Named::of(&entries(3, "x")));
    let notice = outbox
        .next(&entries(3, "x"), None, conditions(), None, false)
        .expect("a Setup leaves a notice owed");
    assert_eq!(ordinals(&notice), Vec::<u64>::new());
    assert_eq!(notice.newest.as_ref().map(|newest| newest.ordinal), Some(3));
    assert_eq!(outbox.answered(Some(NoticeAnswer::Received)), After::Idle);

    // Two entries written after Setup named the third.
    let mut outbox = Outbox::default();
    outbox.set_up(Named::of(&entries(3, "x")));
    let notice = outbox
        .next(&entries(5, "x"), None, conditions(), None, false)
        .unwrap();
    assert_eq!(ordinals(&notice), [4, 5]);

    // A session set up before, with every entry acknowledged, is set up again: the same.
    let mut outbox = Outbox::default();
    outbox.wrote();
    outbox
        .next(&entries(3, "x"), None, conditions(), None, false)
        .unwrap();
    outbox.answered(Some(NoticeAnswer::Received));
    outbox.set_up(Named::of(&entries(3, "x")));
    let notice = outbox
        .next(&entries(4, "x"), None, conditions(), None, false)
        .unwrap();
    assert_eq!(ordinals(&notice), [4]);
}

/// The provider must not keep a call without its result: the entry Setup named is sent
/// again when it changes afterwards, and so is an older entry whose call was still
/// running when Setup was built.
#[test]
fn an_entry_that_changes_after_setup_is_sent_again() {
    // The named entry's call gets its result after Setup.
    let mut outbox = Outbox::default();
    outbox.set_up(Named::of(&entries(3, "running")));
    let notice = outbox
        .next(&entries(3, "the result"), None, conditions(), None, false)
        .unwrap();
    assert_eq!(ordinals(&notice), [3]);

    // An older call, running at Setup, finishes later: the notice starts at its entry.
    let mut outbox = Outbox::default();
    outbox.set_up(Named::of(&running_steps(4, &[1, 3, 4])));
    assert_eq!(
        outbox
            .sent_running
            .iter()
            .map(|sent| sent.ordinal)
            .collect::<Vec<_>>(),
        [2]
    );
    let notice = outbox
        .next(
            &running_steps(4, &[1, 2, 3, 4]),
            None,
            conditions(),
            None,
            false,
        )
        .unwrap();
    assert_eq!(ordinals(&notice), [2, 3, 4]);
}

/// A notice can be unanswered while a step sets the session up again. Its answer then
/// says nothing about what the provider holds since that Setup: it neither makes the
/// next notice replay the window nor asks for another Setup.
#[test]
fn the_answer_to_a_notice_built_before_a_setup_changes_nothing_that_setup_recorded() {
    for answer in [
        Some(NoticeAnswer::Received),
        Some(NoticeAnswer::SetupRequired),
        None,
    ] {
        let mut outbox = Outbox::default();
        outbox.wrote();
        outbox
            .next(&entries(2, "x"), None, conditions(), None, false)
            .unwrap();
        outbox.set_up(Named::of(&entries(3, "x")));
        // Loaded again for each attempt, as the session's state is.
        let mut outbox: Outbox =
            serde_json::from_value(serde_json::to_value(outbox).unwrap()).unwrap();
        assert_ne!(outbox.answered(answer.clone()), After::Setup, "{answer:?}");
        let notice = outbox
            .next(&entries(4, "x"), None, conditions(), None, false)
            .unwrap_or_else(|| panic!("the Setup's notice is still owed after {answer:?}"));
        assert_eq!(ordinals(&notice), [4], "{answer:?}");
    }
}

#[test]
fn changes_while_a_notice_is_unanswered_go_into_the_next_one() {
    let mut outbox = Outbox::default();
    outbox.wrote();
    let first = outbox
        .next(&entries(2, "x"), None, conditions(), None, false)
        .unwrap();
    assert_eq!((first.seq, ordinals(&first)), (1, vec![1, 2]));
    // Two more writes while the first is unanswered: nothing goes out yet.
    outbox.wrote();
    assert!(outbox
        .next(&entries(3, "x"), None, conditions(), None, false)
        .is_none());
    outbox.wrote();
    assert!(outbox
        .next(&entries(4, "x"), None, conditions(), None, false)
        .is_none());
    assert_eq!(
        outbox.answered(Some(NoticeAnswer::Received)),
        After::SendNext
    );
    let second = outbox
        .next(&entries(4, "x"), None, conditions(), None, false)
        .unwrap();
    assert_eq!(
        (second.seq, ordinals(&second)),
        (2, vec![3, 4]),
        "both writes, in one notice"
    );
    assert_eq!(outbox.answered(Some(NoticeAnswer::Received)), After::Idle);
    assert!(
        outbox
            .next(&entries(4, "x"), None, conditions(), None, false)
            .is_none(),
        "nothing changed"
    );
}

#[test]
fn the_newest_entry_is_sent_again_when_it_changed_and_entries_are_compact() {
    let mut outbox = Outbox::default();
    outbox.wrote();
    outbox
        .next(&entries(2, "running"), None, conditions(), None, false)
        .unwrap();
    outbox.answered(Some(NoticeAnswer::Received));
    outbox.wrote();
    let again = outbox
        .next(&entries(2, "finished"), None, conditions(), None, false)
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
    outbox
        .next(&entries(4, "a"), None, conditions(), None, false)
        .unwrap();
    outbox.answered(Some(NoticeAnswer::Received));
    outbox.changed_from(3);
    let notice = outbox
        .next(&entries(3, "b"), None, conditions(), None, false)
        .unwrap();
    assert_eq!(
        notice.events,
        [Event::TranscriptChanged { from_ordinal: 3 }]
    );
    assert_eq!(ordinals(&notice), [3]);
    assert_eq!(notice.newest.as_ref().map(|newest| newest.ordinal), Some(3));
}

/// A revert the provider wasn't told of before a Setup is still reported after it, once,
/// but the entries from there on aren't sent again: the provider read them at Setup.
/// The same holds when the notice reporting it was in flight during the Setup and lost.
#[test]
fn a_revert_not_yet_reported_at_a_setup_is_reported_after_it_without_its_entries() {
    let reverted = [Event::TranscriptChanged { from_ordinal: 2 }];

    let mut outbox = Outbox::default();
    outbox.wrote();
    outbox
        .next(&entries(4, "a"), None, conditions(), None, false)
        .unwrap();
    outbox.answered(Some(NoticeAnswer::Received));
    outbox.changed_from(2);
    outbox.set_up(Named::of(&entries(3, "x")));
    let notice = outbox
        .next(&entries(3, "x"), None, conditions(), None, false)
        .unwrap();
    assert_eq!(notice.events, reverted);
    assert_eq!(ordinals(&notice), Vec::<u64>::new());
    outbox.answered(Some(NoticeAnswer::Received));
    outbox.wrote();
    let next = outbox
        .next(&entries(4, "x"), None, conditions(), None, false)
        .unwrap();
    assert_eq!((next.events.len(), ordinals(&next)), (0, vec![4]));

    let mut outbox = Outbox::default();
    outbox.changed_from(2);
    outbox
        .next(&entries(3, "x"), None, conditions(), None, false)
        .unwrap();
    outbox.set_up(Named::of(&entries(3, "x")));
    assert_eq!(outbox.answered(None), After::Idle);
    let notice = outbox
        .next(&entries(3, "x"), None, conditions(), None, false)
        .unwrap();
    assert_eq!(notice.events, reverted);
    assert_eq!(ordinals(&notice), Vec::<u64>::new());
}

/// A revert that empties the transcript is still reported, with no `newest`.
#[test]
fn a_revert_to_an_empty_transcript_still_sends_its_notice() {
    let mut outbox = Outbox::default();
    outbox.wrote();
    outbox
        .next(&entries(2, "a"), None, conditions(), None, false)
        .unwrap();
    outbox.answered(Some(NoticeAnswer::Received));
    outbox.changed_from(1);
    let notice = outbox.next(&[], None, conditions(), None, false).unwrap();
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
    let first = outbox
        .next(&entries(1, "a"), None, conditions(), None, false)
        .unwrap();
    assert_eq!(first.events, std::slice::from_ref(&refused));
    assert_eq!(
        outbox.answered(None),
        After::Idle,
        "a failed call isn't retried at once"
    );
    outbox.event(Event::MarkerWritten { version: 3 });
    let next = outbox
        .next(&entries(1, "a"), None, conditions(), None, false)
        .unwrap();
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
        let first = outbox
            .next(&entries(5, "x"), None, conditions(), None, false)
            .unwrap();
        assert_eq!(ordinals(&first), vec![1, 2, 3, 4, 5]);
        assert_eq!(outbox.answered(Some(NoticeAnswer::Received)), After::Idle);
        // Entries 6 to 8 go out, and the notice fails or isn't taken.
        outbox.wrote();
        let lost = outbox
            .next(&entries(8, "x"), None, conditions(), None, false)
            .unwrap();
        assert_eq!(ordinals(&lost), vec![6, 7, 8]);
        outbox.answered(answer());
        assert!(
            outbox.dirty,
            "a notice that wasn't received leaves the outbox owing it"
        );
        // The next notice carries them again, with what was written since.
        let next = outbox
            .next(&entries(9, "x"), None, conditions(), None, false)
            .unwrap();
        assert_eq!(
            ordinals(&next),
            vec![6, 7, 8, 9],
            "setup_required: {setup_required}"
        );
        assert_eq!(outbox.answered(Some(NoticeAnswer::Received)), After::Idle);
        outbox.wrote();
        let after = outbox
            .next(&entries(10, "x"), None, conditions(), None, false)
            .unwrap();
        assert_eq!(ordinals(&after), vec![10]);
    }
}

#[test]
fn a_revert_reported_by_a_lost_notice_is_reported_again() {
    let mut outbox = Outbox::default();
    outbox.wrote();
    outbox
        .next(&entries(5, "x"), None, conditions(), None, false)
        .unwrap();
    outbox.answered(Some(NoticeAnswer::Received));
    outbox.changed_from(3);
    let lost = outbox
        .next(&entries(4, "x"), None, conditions(), None, false)
        .unwrap();
    assert_eq!(
        lost.events,
        vec![Event::TranscriptChanged { from_ordinal: 3 }]
    );
    outbox.answered(None);
    let again = outbox
        .next(&entries(4, "x"), None, conditions(), None, false)
        .unwrap();
    assert_eq!(
        again.events,
        vec![Event::TranscriptChanged { from_ordinal: 3 }]
    );
    assert_eq!(ordinals(&again), vec![3, 4]);
}

fn counting(cache: &Cache) -> Counting<'_> {
    cache.counting(&conditions().model)
}

fn with_surface_counts(conditions: Conditions) -> Conditions {
    conditions
        .with_system_tokens(SurfaceTokens::new(120, false))
        .with_tools_tokens(SurfaceTokens::new(340, false))
}

fn compact_size(entries: &[Entry]) -> usize {
    serde_json::to_vec(&entries.iter().map(compact).collect::<Vec<_>>())
        .unwrap()
        .len()
}

/// One user turn whose compact entries array is `size` bytes without counts.
fn user_turn_of(size: usize) -> Vec<Entry> {
    let turn = |text: String| {
        let rows = [json!({"id": "u1", "type": "user", "time": {"created": 1}, "text": text})];
        let mut entries = opencode2::entries(&rows, 1, &Known::default()).unwrap();
        number(0, &mut entries);
        entries
    };
    let around = compact_size(&turn("a".into())) - 1;
    // Words, so the tokenizer splits the text as it would prose.
    let words = "lorem ".repeat((size - around) / 6);
    let padding = "b".repeat(size - around - words.len());
    let entries = turn(format!("{words}{padding}"));
    assert_eq!(compact_size(&entries), size);
    entries
}

/// A reader drops counts that come without their family, so a notice carrying any names
/// it: entry counts, and the conditions' system and tool counts alone.
#[test]
fn a_notice_carrying_counts_names_their_family() {
    let cache = Cache::default();
    let mut outbox = Outbox::default();
    outbox.wrote();
    let notice = outbox
        .next(
            &entries(2, "x"),
            None,
            conditions(),
            Some(&counting(&cache)),
            false,
        )
        .unwrap();
    assert!(notice.entries.iter().all(carries_counts), "{notice:?}");
    let sent = serde_json::to_value(&notice).unwrap();
    assert_eq!(sent["token_family"], "claude-v5/1", "{sent}");
    assert_eq!(sent["token_family_exact"], true, "{sent}");
    outbox.answered(Some(NoticeAnswer::Received));

    outbox.wrote();
    let surface = outbox
        .next(
            &entries(2, "x"),
            None,
            with_surface_counts(conditions()),
            Some(&counting(&cache)),
            false,
        )
        .unwrap();
    assert!(surface.entries.is_empty(), "nothing new to carry");
    assert_eq!(surface.token_family.as_deref(), Some("claude-v5/1"));
    outbox.answered(Some(NoticeAnswer::Received));

    outbox.wrote();
    let bare = outbox
        .next(
            &entries(2, "x"),
            None,
            conditions(),
            Some(&counting(&cache)),
            false,
        )
        .unwrap();
    assert_eq!(
        (bare.token_family, bare.token_family_exact),
        (None, None),
        "a notice carrying no count names no family"
    );
}

/// Over the budget a notice's entries lose their counts first and are sent without
/// them; only entries still over it are left out. The family stays while the
/// conditions' counts do.
#[test]
fn over_its_budget_a_notice_drops_entry_counts_first_then_the_entries() {
    let cache = Cache::default();
    let fits_bare = user_turn_of(ENTRIES_BUDGET_BYTES);
    for conditions in [conditions(), with_surface_counts(conditions())] {
        let surface = conditions.system_tokens.is_some();
        let mut outbox = Outbox::default();
        outbox.wrote();
        let notice = outbox
            .next(&fits_bare, None, conditions, Some(&counting(&cache)), false)
            .unwrap();
        assert_eq!(ordinals(&notice), vec![1], "the entry fits without counts");
        assert!(!notice.entries.iter().any(carries_counts));
        assert_eq!(notice.token_family.is_some(), surface);
    }
    let mut counted = compact(&fits_bare[0]);
    counting(&cache).add(&fits_bare[0], &mut counted);
    assert!(
        serde_json::to_vec(&[counted]).unwrap().len() > ENTRIES_BUDGET_BYTES,
        "with its counts the entry is over the budget"
    );

    let mut outbox = Outbox::default();
    outbox.wrote();
    let over = user_turn_of(ENTRIES_BUDGET_BYTES + 1);
    let notice = outbox
        .next(
            &over,
            None,
            with_surface_counts(conditions()),
            Some(&counting(&cache)),
            false,
        )
        .unwrap();
    assert!(notice.entries.is_empty());
    assert_eq!(notice.newest.unwrap().digest, over[0].digest);
    assert_eq!(notice.token_family.as_deref(), Some("claude-v5/1"));
}

/// A notice names the agent a relayed message speaks for only to a provider that declared
/// `compaction-entry-speaks-for/v1` at its last Setup. To any other provider the notice is
/// byte for byte the notice of the same messages mapped with no mark. The mark is in no
/// checksum, so the entry, and the newest entry a notice names, keep their digests.
#[test]
fn a_notice_names_the_agent_a_message_speaks_for_only_to_a_provider_that_declared_it() {
    let messages =
        [json!({"id": "u1", "type": "user", "time": {"created": 1}, "text": "relayed words"})];
    let map = |known: &Known| {
        let mut entries = opencode2::entries(&messages, 1, known).unwrap();
        number(0, &mut entries);
        entries
    };
    let mut known = Known::default();
    known
        .speaks_for
        .insert("u1".into(), SpeaksFor::new("agent-a").with_name("Ada"));
    let (plain, marked) = (map(&Known::default()), map(&known));
    assert_eq!(plain[0].digest, marked[0].digest);
    let notice = |entries: &[Entry], declared| {
        let mut outbox = Outbox::default();
        outbox.wrote();
        serde_json::to_value(
            outbox
                .next(entries, None, conditions(), None, declared)
                .unwrap(),
        )
        .unwrap()
    };
    let declared = notice(&marked, true);
    assert_eq!(
        declared["entries"][0]["speaks_for"],
        json!({"agent_id": "agent-a", "name": "Ada"}),
        "{declared}"
    );
    assert_eq!(declared["newest"], notice(&plain, false)["newest"]);
    let undeclared = notice(&marked, false);
    assert!(
        undeclared["entries"][0].get("speaks_for").is_none(),
        "{undeclared}"
    );
    assert_eq!(
        serde_json::to_vec(&undeclared).unwrap(),
        serde_json::to_vec(&notice(&plain, false)).unwrap()
    );
}

/// A Pi journal row with id `id` holding `message`.
fn pi_row(id: &str, message: serde_json::Value) -> serde_json::Value {
    json!({"type": "message", "id": id, "parentId": null,
        "timestamp": "2026-11-05T10:00:00.000Z", "message": message})
}

/// A Pi step calling `bash` twice, `call_1` and `call_2`, after a prompt.
fn two_calls() -> Vec<serde_json::Value> {
    vec![
        pi_row(
            "u1",
            json!({"role": "user", "content": [{"type": "text", "text": "go"}]}),
        ),
        pi_row(
            "a2",
            json!({"role": "assistant", "stopReason": "toolUse", "content": [
                {"type": "toolCall", "id": "call_1", "name": "bash", "arguments": {"command": "ls"}},
                {"type": "toolCall", "id": "call_2", "name": "bash", "arguments": {"command": "pwd"}}]}),
        ),
    ]
}

fn pi_result(id: &str, call: &str) -> serde_json::Value {
    pi_row(
        id,
        json!({"role": "toolResult", "toolCallId": call, "toolName": "bash", "isError": false,
            "content": [{"type": "text", "text": format!("output of {call}")}]}),
    )
}

fn pi_entries(rows: &[serde_json::Value]) -> Vec<Entry> {
    let mut entries = crate::neutral::pi::entries(rows, 1, &Known::default()).unwrap();
    number(0, &mut entries);
    entries
}

/// The statuses and output sizes of the tool parts of the entry `mid` in `notice`.
fn calls_in(
    notice: &cortexkit_role_compaction::notice::NoticeRequest,
    mid: &str,
) -> Vec<(ToolStatus, Option<u64>)> {
    notice
        .entries
        .iter()
        .find(|entry| entry.mid == mid)
        .unwrap_or_else(|| panic!("{mid} isn't carried: {:?}", ordinals(notice)))
        .parts
        .iter()
        .filter_map(|part| match &part.body {
            PartBody::Tool(tool) => Some((tool.status.clone(), tool.output_bytes)),
            _ => None,
        })
        .collect()
}

/// A notice sent and received for `rows`, a Pi session's rows.
fn received(outbox: &mut Outbox, rows: &[serde_json::Value]) -> NoticeRequest {
    outbox.wrote();
    let notice = outbox
        .next(&pi_entries(rows), None, conditions(), None, false)
        .expect("a notice goes out");
    outbox.answered(Some(NoticeAnswer::Received));
    notice
}

/// A step's second call finishes after its first one's result was sent, so after newer
/// entries: the step is sent again with both calls finished, though it is no longer the
/// newest entry the provider was sent.
#[test]
fn a_step_is_sent_again_when_its_second_call_finishes_after_the_first() {
    let mut rows = two_calls();
    let mut outbox = Outbox::default();
    received(&mut outbox, &rows);
    rows.push(pi_result("r3", "call_1"));
    let first = received(&mut outbox, &rows);
    assert_eq!(
        calls_in(&first, "a2"),
        [
            (ToolStatus::Completed, Some(16)),
            (ToolStatus::Running, None)
        ]
    );
    rows.push(pi_result("r4", "call_2"));
    let second = received(&mut outbox, &rows);
    assert_eq!(ordinals(&second), [2, 3, 4], "the step and what follows it");
    assert_eq!(
        calls_in(&second, "a2"),
        [
            (ToolStatus::Completed, Some(16)),
            (ToolStatus::Completed, Some(16))
        ]
    );
    assert!(outbox.sent_running.is_empty(), "{:?}", outbox.sent_running);
}

/// A step's second call that Pi closes without a result, a prompt following its first
/// call's result: the step is sent again with that call the error Pi sends the model.
#[test]
fn a_step_is_sent_again_when_its_second_call_is_closed_without_a_result() {
    let mut rows = two_calls();
    let mut outbox = Outbox::default();
    received(&mut outbox, &rows);
    rows.push(pi_result("r3", "call_1"));
    received(&mut outbox, &rows);
    rows.push(pi_row(
        "u4",
        json!({"role": "user", "content": [{"type": "text", "text": "never mind"}]}),
    ));
    let notice = received(&mut outbox, &rows);
    assert_eq!(ordinals(&notice), [2, 3, 4]);
    assert_eq!(
        calls_in(&notice, "a2"),
        [
            (ToolStatus::Completed, Some(16)),
            (ToolStatus::Error, Some("No result provided".len() as u64))
        ]
    );
}

/// A session whose provider holds a running call and that changes no further sends no
/// notice, however often it is asked to: an unchanged running entry is never resent.
#[test]
fn an_idle_session_with_a_running_call_sends_no_notice() {
    let mut rows = two_calls();
    rows.push(pi_result("r3", "call_1"));
    rows.push(json!({"type": "model_change", "id": "mc", "parentId": "r3",
        "timestamp": "2026-11-05T10:00:00.000Z", "provider": "anthropic", "modelId": "claude"}));
    let mut outbox = Outbox::default();
    received(&mut outbox, &rows[..2]);
    received(&mut outbox, &rows);
    assert_eq!(outbox.sent_running.len(), 1, "{:?}", outbox.sent_running);
    for _ in 0..5 {
        outbox.wrote();
        assert!(
            outbox
                .next(&pi_entries(&rows), None, conditions(), None, false)
                .is_none(),
            "an unchanged running call was sent again"
        );
    }
}

/// `count` OpenCode 2 steps, each with a call still running, except those in `finished`.
fn running_steps(count: u64, finished: &[u64]) -> Vec<Entry> {
    let messages: Vec<_> = (1..=count)
        .map(|n| {
            let status = if finished.contains(&n) {
                "completed"
            } else {
                "running"
            };
            json!({"id": format!("m{n}"), "type": "assistant", "time": {"created": n},
                   "content": [{"type": "tool", "id": format!("c{n}"), "name": "bash",
                                "state": {"status": status, "input": {},
                                          "content": [{"type": "text", "text": "done"}]}}]})
        })
        .collect();
    let mut entries = opencode2::entries(&messages, 1, &Known::default()).unwrap();
    number(0, &mut entries);
    entries
}

/// The outbox keeps at most [`super::RUNNING_KEPT`] running entries, the oldest: a
/// change to one of them is sent, a change to one past them waits for the provider's next
/// full read.
#[test]
fn the_running_entries_kept_are_bounded_to_the_oldest() {
    let count = super::RUNNING_KEPT as u64 + 6;
    let mut outbox = Outbox::default();
    outbox.wrote();
    outbox
        .next(&running_steps(count, &[]), None, conditions(), None, false)
        .unwrap();
    outbox.answered(Some(NoticeAnswer::Received));
    let kept: Vec<u64> = outbox.sent_running.iter().map(|c| c.ordinal).collect();
    assert_eq!(kept, (1..=super::RUNNING_KEPT as u64).collect::<Vec<_>>());

    let past = super::RUNNING_KEPT as u64 + 2;
    outbox.wrote();
    assert!(
        outbox
            .next(
                &running_steps(count, &[past]),
                None,
                conditions(),
                None,
                false
            )
            .is_none(),
        "a change past the bound was sent"
    );
    outbox.wrote();
    let notice = outbox
        .next(
            &running_steps(count, &[past, 3]),
            None,
            conditions(),
            None,
            false,
        )
        .expect("a change within the bound is sent");
    assert_eq!(ordinals(&notice)[0], 3);
}

/// An outbox with no running entry stores exactly what it stored before running entries
/// were kept, and a build from before then reads one that keeps some.
#[test]
fn the_stored_outbox_is_unchanged_without_running_entries_and_readable_by_older_builds() {
    let outbox = Outbox {
        seq: 3,
        dirty: true,
        sent_newest: Some(Cursor::new(2, "m2", "d")),
        ..Outbox::default()
    };
    assert_eq!(
        serde_json::to_string(&outbox).unwrap(),
        r#"{"seq":3,"dirty":true,"sent_newest":{"ordinal":2,"mid":"m2","digest":"d"}}"#
    );
    assert_eq!(
        serde_json::to_string(&Outbox::default()).unwrap(),
        r#"{"seq":0}"#
    );
    // A Setup with no notice in flight and no running call adds no member either.
    let mut set_up = Outbox::default();
    set_up.set_up(Named::of(&[]));
    assert_eq!(
        serde_json::to_string(&set_up).unwrap(),
        r#"{"seq":0,"dirty":true}"#
    );

    // The outbox's shape in a build from before running entries were kept.
    #[derive(serde::Deserialize, Debug)]
    struct Before {
        seq: u64,
        #[serde(default, rename = "in_flight")]
        _in_flight: bool,
        #[serde(default, rename = "dirty")]
        _dirty: bool,
        #[serde(default, rename = "sent_newest")]
        _sent_newest: Option<Cursor>,
        #[serde(default, rename = "sending_newest")]
        _sending_newest: Option<Cursor>,
        #[serde(default, rename = "sending_changed_from")]
        _sending_changed_from: Option<u64>,
        #[serde(default, rename = "changed_from")]
        _changed_from: Option<u64>,
        #[serde(default, rename = "events")]
        _events: Vec<Event>,
        #[serde(default, rename = "sending")]
        _sending: Vec<Event>,
        #[serde(default, rename = "sent_context")]
        _sent_context: Option<super::NoticeContext>,
        #[serde(default, rename = "sending_context")]
        _sending_context: Option<super::NoticeContext>,
    }
    let mut keeping = outbox.clone();
    keeping.sent_running = vec![Cursor::new(1, "m1", "d1")];
    keeping.sending_running = vec![Cursor::new(1, "m1", "d2")];
    let stored = serde_json::to_string(&keeping).unwrap();
    assert!(stored.contains("sent_running") && stored.contains("sending_running"));
    let before: Before = serde_json::from_str(&stored).unwrap();
    assert_eq!(before.seq, 3);
    assert_eq!(serde_json::from_str::<Outbox>(&stored).unwrap(), keeping);
}
