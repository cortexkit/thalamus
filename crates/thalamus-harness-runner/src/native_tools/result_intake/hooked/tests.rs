use super::*;
use limit::{HostUnit, MAX_MODEL_VISIBLE_BYTES};
use serde_json::json;

fn text(body: &Value) -> HookedText {
    HookedText::of_result(body, None).expect("the result has text")
}

fn typed(body: &Value) -> HookedText {
    let decoded: ToolResult = serde_json::from_value(body.clone()).unwrap();
    HookedText::of_result(body, Some(&decoded)).expect("the result has text")
}

fn parts(texts: &[&str]) -> Value {
    let parts = texts
        .iter()
        .map(|text| json!({"type": "text", "text": text}));
    json!({"content": parts.collect::<Vec<_>>()})
}

fn ops(ops: Value) -> Vec<Operation> {
    serde_json::from_value(ops).unwrap()
}

fn texts(content: &[Value]) -> Vec<&str> {
    let texts = content.iter().map(|part| part["text"].as_str());
    texts.map(Option::unwrap).collect()
}

fn blocks_len(text: &HookedText) -> usize {
    serde_json::to_vec(&text.blocks()).unwrap().len()
}

/// `count` lines of ten bytes each.
fn lines(count: usize) -> String {
    (0..count).map(|n| format!("{n:09}\n")).collect()
}

#[test]
fn json_is_measured_as_it_is_written() {
    let every: String = (0..0x250).filter_map(char::from_u32).collect();
    for sample in [&*every, "", "plain", "\"\\\u{1f600}\u{7f}\u{2028}"] {
        let written = serde_json::to_string(sample).unwrap();
        assert_eq!(json_bytes(sample) + 2, written.len(), "{sample:?}");
    }
}

/// The bound is on the blocks as JSON: line breaks count two bytes there, so a text within
/// the bound as plain text can be over it.
#[test]
fn a_text_over_the_bound_is_cut_to_it_as_json_and_the_counts_say_what_is_missing() {
    let whole = lines(1_000);
    let max = whole.len() + 100;
    let mut over = text(&parts(&[&whole]));
    assert!(blocks_len(&over) > max && whole.len() < max);
    assert!(over.fit(max));
    assert!(blocks_len(&over) <= max);
    let kept = over.blocks().remove(0);
    assert!(whole.starts_with(&kept) && kept.ends_with('\n'));
    // One more line would not have fit.
    assert!(blocks_len(&over) + 11 > max);
    let left_out = over.left_out().unwrap();
    assert_eq!(left_out.bytes_omitted, whole.len() - kept.len());
    assert_eq!(left_out.lines_omitted, 1_000 - kept.lines().count());

    // Exactly at the bound nothing is cut.
    let mut fits = text(&parts(&[&whole]));
    let exact = blocks_len(&fits);
    assert!(fits.fit(exact));
    assert_eq!(fits.left_out(), None);
    assert!(fits.fit(exact - 1));
    assert!(fits.left_out().is_some());
}

#[test]
fn the_bound_cuts_a_long_line_at_a_character_and_never_inside_a_line_break() {
    let mut long = text(&parts(&[&"ä".repeat(100)]));
    assert!(long.fit(55));
    assert_eq!(long.blocks(), ["ä".repeat(25)]);
    let mut broken = text(&parts(&["abcdef\r\nghi"]));
    // Room for `abcdef\r`, whose JSON takes eight bytes, but not for the line break's end.
    assert!(broken.fit(4 + 8));
    assert_eq!(broken.blocks(), ["abcdef"]);
    assert_eq!(broken.left_out(), Some(ResultCut::new(1, 5)));
}

/// What was added stays through a later cut to the bound, and is reserved for first. When it
/// is over the bound alone, the text can't be brought down to it.
#[test]
fn the_bound_leaves_what_hooks_added_and_says_when_that_is_too_much() {
    let mut long = text(&parts(&[&lines(50), "second", "third"]));
    long.apply(&ops(json!([
        {"op": "append", "block": 1, "text": "ADDED"},
        {"op": "prepend", "block": 0, "text": "FIRST"},
    ])));
    assert!(long.fit(100));
    let blocks = long.blocks();
    assert_eq!(blocks.len(), 2, "{blocks:?}");
    assert!(blocks[0].starts_with("FIRST000000000\n"));
    assert_eq!(blocks[1], "ADDED");
    assert!(blocks_len(&long) <= 100);
    assert!(!long.fit(10));
}

/// A provider appends a line to a result that is cut: the line is there, whole, before the
/// note, and the counts are those of the tool's text alone.
#[test]
fn added_text_is_not_counted_and_not_cut() {
    let whole = lines(6_000);
    let mut plain = text(&parts(&[&whole]));
    plain.apply(&[]);
    let (without, cut) = plain.finish(None);
    let cut = cut.unwrap();
    let mut hooked = text(&parts(&[&whole]));
    let long = "x".repeat(MAX_MODEL_VISIBLE_BYTES);
    hooked.apply(&ops(json!([
        {"op": "append", "block": 0, "text": "[checked]"},
        {"op": "prepend", "block": 0, "text": long},
    ])));
    let (with, hooked_cut) = hooked.finish(None);
    assert_eq!(hooked_cut, Some(cut));
    let kept = texts(&without)[0].to_owned();
    assert!(kept.len() <= MAX_MODEL_VISIBLE_BYTES);
    assert_eq!(
        texts(&with),
        [
            format!("{long}{kept}[checked]"),
            format!("\n{}", limit::cut_note(&cut)),
        ]
    );
}

/// A block that the cut keeps nothing of stays when a hook added text to it, and only then.
#[test]
fn a_block_the_cut_empties_stays_for_what_was_added_to_it() {
    let result = parts(&[&lines(6_000), "gone", "emptied"]);
    let mut hooked = text(&result);
    hooked.apply(&ops(json!([{"op": "append", "block": 2, "text": "kept"}])));
    let (content, cut) = hooked.finish(None);
    let texts = texts(&content);
    assert_eq!(texts.len(), 3);
    assert_eq!(texts[1], "kept");
    assert!(texts[2].starts_with("\n[The runner cut this result: "));
    let kept = texts[0].len();
    assert_eq!(cut.unwrap().bytes_omitted, 60_000 - kept + 4 + 7);
}

/// A replaced text is the block's own: it counts, it can be cut, and what earlier hooks had
/// added to the block goes with it. A replacement within the limits leaves no note.
#[test]
fn replaced_text_counts_and_takes_earlier_additions_with_it() {
    let mut shorter = text(&parts(&[&lines(6_000)]));
    shorter.apply(&ops(json!([
        {"op": "append", "block": 0, "text": "early"},
        {"op": "replace", "block": 0, "value": "short"},
        {"op": "append", "block": 0, "text": " late"},
    ])));
    assert!(shorter.replaced());
    let (content, cut) = shorter.finish(None);
    assert_eq!((texts(&content), cut), (vec!["short late"], None));

    let mut longer = text(&parts(&["small"]));
    longer.apply(&ops(
        json!([{"op": "replace", "block": 0, "value": lines(6_000)}]),
    ));
    let (_, cut) = longer.finish(None);
    assert!(cut.unwrap().bytes_omitted >= 60_000 - MAX_MODEL_VISIBLE_BYTES);
}

/// The final counts are those against everything the tool answered: what the bound left out
/// and what the cut left out.
#[test]
fn the_final_counts_add_up_what_the_bound_and_the_cut_left_out() {
    let whole = lines(150_000);
    let mut hooked = text(&parts(&[&whole]));
    assert!(hooked.fit(1_048_576));
    assert!(hooked.left_out().is_some());
    let (content, cut) = hooked.finish(None);
    let kept = texts(&content)[0];
    let cut = cut.unwrap();
    assert_eq!(cut.bytes_omitted, whole.len() - kept.len());
    assert_eq!(cut.lines_omitted, 150_000 - kept.lines().count());
    assert_eq!(texts(&content)[1], limit::cut_note(&cut));

    // A replacement that fits still says what no hook has seen.
    let mut hooked = text(&parts(&[&whole]));
    assert!(hooked.fit(1_048_576));
    let left_out = hooked.left_out();
    hooked.apply(&ops(
        json!([{"op": "replace", "block": 0, "value": "clean"}]),
    ));
    let (content, cut) = hooked.finish(None);
    assert_eq!(cut, left_out);
    assert_eq!(texts(&content)[0], "clean");
    assert_eq!(content.len(), 2);
}

/// Under a host's own limit added text counts: the own text makes room for it.
#[test]
fn a_hosts_limit_holds_with_what_was_added() {
    let host = HostErrorLimit::new(HostUnit::Utf8Bytes, 10_240, "\n");
    let mut hooked = text(&parts(&[&lines(2_000), "tail"]));
    let added = "a".repeat(3_000);
    hooked.apply(&ops(json!([
        {"op": "append", "block": 0, "text": added},
        {"op": "prepend", "block": 1, "text": "head of the second"},
    ])));
    let (content, cut) = hooked.finish(Some(&host));
    let texts = texts(&content);
    let joined = texts.join("\n");
    assert!(joined.len() <= host.max, "{}", joined.len());
    // No whole line more would have fit.
    assert!(joined.len() + 10 > host.max, "{}", joined.len());
    assert!(texts[0].ends_with(&added));
    assert_eq!(texts[1], "head of the second");
    let own = texts[0].len() - added.len();
    assert_eq!(cut.unwrap().bytes_omitted, 20_000 + 4 - own);

    // The limit was measured only for results made of text.
    let mut pictured = typed(&json!({"content": [
        {"type": "text", "text": lines(2_000)},
        {"type": "image", "mimeType": "image/png", "data": "AAAA", "width": 1, "height": 1},
    ]}));
    pictured.apply(&ops(json!([{"op": "append", "block": 0, "text": "x"}])));
    let (_, cut) = pictured.finish(Some(&host));
    assert_eq!(cut, None);
}

#[test]
fn pictures_and_unknown_parts_stay_where_they_are() {
    let picture = json!({"type": "image", "mimeType": "image/png", "data": "AAAA",
        "width": 1, "height": 1, "provider_note": "as it came"});
    let unknown = json!({"type": "chart", "points": [1, 2]});
    let body = json!({"content": [picture, {"type": "text", "text": "key"}, unknown,
        {"type": "text", "text": "tail"}]});
    let mut hooked = typed(&body);
    assert_eq!(hooked.blocks(), ["key", "tail"]);
    hooked.apply(&ops(
        json!([{"op": "replace", "block": 0, "value": "[hidden]"}]),
    ));
    let (content, _) = hooked.finish(None);
    assert_eq!(
        content,
        [
            picture,
            json!({"type": "text", "text": "[hidden]"}),
            unknown,
            json!({"type": "text", "text": "tail"}),
        ]
    );
    // An older reply's picture may give no size.
    let picture = json!({"type": "image", "mimeType": "image/png", "data": "AAAA"});
    let mut hooked = text(&json!({"content": [picture, {"type": "text", "text": "key"}]}));
    hooked.apply(&ops(json!([{"op": "append", "block": 0, "text": "!"}])));
    let (content, _) = hooked.finish(None);
    assert_eq!(content, [picture, json!({"type": "text", "text": "key!"})]);
}

#[test]
fn a_result_without_text_has_nothing_for_a_hook() {
    for body in [
        json!({"content": []}),
        json!({"structuredContent": {"key": "value"}}),
        json!({"content": [{"type": "image", "mimeType": "image/png", "data": "AAAA"}]}),
    ] {
        assert!(HookedText::of_result(&body, None).is_none(), "{body}");
    }
    for (body, block) in [
        (json!("bare"), "bare"),
        (json!({"output": "old", "content": []}), "old"),
        (json!({"output": ""}), ""),
    ] {
        assert_eq!(text(&body).blocks(), [block]);
    }
}

/// After a `replace` only the content, the failure and the call's state stay. Without one
/// every member does.
#[test]
fn only_a_replaced_result_loses_its_other_members() {
    let body = json!({"content": [{"type": "text", "text": "key"}], "isError": false,
        "structuredContent": {"secret": "key"}, "title": "key", "error": {"message": "key"},
        "errorCode": "denied", "held": {"reason": "running"}, "output": "key"});
    let content = vec![json!({"type": "text", "text": "x"})];
    let replaced = rebuilt(body.clone(), content.clone(), true, true);
    assert_eq!(
        replaced,
        json!({"content": content, "isError": true, "errorCode": "denied",
            "held": {"reason": "running"}})
    );
    let mut added = body.clone();
    added["content"] = json!(content);
    added.as_object_mut().unwrap().remove("output");
    assert_eq!(rebuilt(body, content.clone(), true, false), added);
    assert_eq!(
        rebuilt(json!("bare"), content.clone(), false, false),
        json!({"content": content})
    );
}

/// A refusal's additions stay whole, and the host's limit holds for the whole refusal as the
/// host gets it, escapes and all.
#[test]
fn a_refusal_makes_room_for_what_was_added() {
    let message = "a \"quoted\" line\n".repeat(4_000);
    let added = |message: &str| {
        let mut text = HookedText::of_message(message.to_owned());
        text.apply(&ops(
            json!([{"op": "append", "block": 0, "text": "[checked]"}]),
        ));
        assert_eq!(text.plain_message(), None);
        text
    };
    let detail = json!({"path": "/tmp"});
    let refused = |outcome: Outcome| match outcome {
        Outcome::ProviderError {
            code,
            message,
            detail,
        } => (code, message, detail),
        other => panic!("{other:?}"),
    };
    let (outcome, cut) = added(&message).finish_refusal("no".into(), detail.clone(), None, "k");
    let (code, shown, kept_detail) = refused(outcome);
    let cut = cut.unwrap();
    let own = message.len() - cut.bytes_omitted;
    assert!(own <= MAX_MODEL_VISIBLE_BYTES);
    assert_eq!((&*code, &kept_detail), ("no", &detail));
    assert_eq!(
        shown,
        format!("{}[checked]\n{}", &message[..own], limit::cut_note(&cut))
    );

    let host = crate::native_tools::claude_code_failed_results();
    let limit = Some((host, host.limit.clone()));
    let (outcome, cut) = added(&message).finish_refusal("no".into(), detail, limit, "k");
    let units = host.limit.unit.measure(&(host.refusal_text)(&outcome));
    assert!(units <= host.limit.max, "{units}");
    assert!(units + 40 > host.limit.max, "{units}");
    let (_, shown, _) = refused(outcome);
    assert!(shown.contains("[checked]\n[The runner cut"), "{shown}");
    assert!(cut.unwrap().bytes_omitted > 40_000);
}
