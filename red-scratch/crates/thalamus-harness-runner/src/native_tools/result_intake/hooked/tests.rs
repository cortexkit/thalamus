use super::*;
use limit::{HostUnit, HOOK_BLOCKS_MAX_BYTES, MAX_MODEL_VISIBLE_BYTES};
use serde_json::json;

fn reply(body: &Value) -> HookedReply {
    HookedReply::of_result(body, None).expect("the result has something for a hook")
}

fn typed(body: &Value) -> HookedReply {
    let decoded: ToolResult = serde_json::from_value(body.clone()).unwrap();
    HookedReply::of_result(body, Some(&decoded)).expect("the result has something for a hook")
}

fn parts(texts: &[&str]) -> Value {
    let parts = texts
        .iter()
        .map(|text| json!({"type": "text", "text": text}));
    json!({"content": parts.collect::<Vec<_>>()})
}

/// One hook that is asked about `reply` and answers `ops`.
fn answer(reply: &mut HookedReply, reads_data: bool, ops: Value) -> HookBlocks {
    let sent = reply.request(reads_data).unwrap().unwrap();
    let ops: Vec<Operation> = serde_json::from_value(ops).unwrap();
    reply.apply(&ops).unwrap();
    sent
}

fn finish(reply: HookedReply, body: &Value) -> (Value, Option<ResultCut>) {
    reply.finish(body.clone(), None, None)
}

fn texts(result: &Value) -> Vec<&str> {
    let parts = result["content"].as_array().unwrap().iter();
    parts.map(|part| part["text"].as_str().unwrap()).collect()
}

/// `count` lines of ten bytes each.
fn lines(count: usize) -> String {
    (0..count).map(|n| format!("{n:09}\n")).collect()
}

/// A provider appends a line to a result that is cut: the line is there, whole, before the
/// note, and the counts are those of the tool's text alone.
#[test]
fn added_text_is_not_counted_and_not_cut() {
    let body = parts(&[&lines(6_000)]);
    let (without, cut) = finish(reply(&body), &body);
    let cut = cut.unwrap();
    let kept = texts(&without)[0].to_owned();
    assert!(kept.len() <= MAX_MODEL_VISIBLE_BYTES);
    let mut hooked = reply(&body);
    let long = "x".repeat(MAX_MODEL_VISIBLE_BYTES);
    answer(
        &mut hooked,
        false,
        json!([
            {"op": "append", "block": 0, "text": "[checked]"},
            {"op": "prepend", "block": 0, "text": long},
        ]),
    );
    let (with, hooked_cut) = finish(hooked, &body);
    assert_eq!(hooked_cut, Some(cut));
    assert_eq!(
        texts(&with),
        [
            format!("{long}{kept}[checked]"),
            format!("\n{}", limit::cut_note(&cut)),
        ]
    );
}

/// The final counts are those against everything the tool answered: what the bound of a hook
/// call left out and what the cut left out.
#[test]
fn the_final_counts_add_up_what_the_bound_and_the_cut_left_out() {
    let whole = lines(150_000);
    let body = parts(&[&whole]);
    let mut hooked = reply(&body);
    let sent = answer(&mut hooked, false, json!([]));
    assert!(serde_json::to_vec(&sent.blocks).unwrap().len() <= HOOK_BLOCKS_MAX_BYTES);
    assert!(hooked.changed(), "the end of the text is gone");
    let (result, cut) = finish(hooked, &body);
    let kept = texts(&result)[0];
    let cut = cut.unwrap();
    assert_eq!(cut.bytes_omitted, whole.len() - kept.len());
    assert_eq!(cut.lines_omitted, 150_000 - kept.lines().count());

    // A replacement that fits still says what no hook has seen.
    let mut hooked = reply(&body);
    let sent = answer(
        &mut hooked,
        false,
        json!([{"op": "replace", "block": 0, "value": "clean"}]),
    );
    let (result, cut) = finish(hooked, &body);
    assert!(cut.is_some());
    assert_eq!(cut, sent.cut);
    assert_eq!(texts(&result)[0], "clean");
}

/// Under a host's own limit added text counts: the own text makes room for it. The limit for
/// failed results holds for an older reply that says so in its own way, too.
#[test]
fn a_hosts_limit_holds_with_what_was_added() {
    let host = HostErrorLimit::new(HostUnit::Utf8Bytes, 10_240, "\n");
    let added = "a".repeat(3_000);
    let mut body = parts(&[&lines(2_000), "tail"]);
    for failed in [false, true] {
        if failed {
            body["error"] = json!({"message": "no"});
        }
        let mut hooked = reply(&body);
        answer(
            &mut hooked,
            false,
            json!([{"op": "append", "block": 0, "text": added}]),
        );
        let limits = if failed {
            (Some(&host), None)
        } else {
            (None, Some(&host))
        };
        let (result, _) = hooked.finish(body.clone(), limits.0, limits.1);
        let joined = texts(&result).join("\n");
        assert!(joined.len() <= host.max, "{}", joined.len());
        // No whole line more would have fit.
        assert!(joined.len() + 10 > host.max, "{}", joined.len());
        assert!(texts(&result)[0].ends_with(&added));
    }
}

/// Pictures stay where they are. After a `replace` a picture loses the words about it, and a
/// part of a type that nobody here knows goes, because the replaced text can stand in both.
#[test]
fn pictures_stay_and_what_stands_beside_them_goes_with_the_replaced_text() {
    let picture = json!({"type": "image", "mimeType": "image/png", "data": "AAAA",
        "width": 1, "height": 1, "alt": "the key", "provider_note": "the key"});
    let unknown = json!({"type": "chart", "title": "the key"});
    let body = json!({"content": [picture, {"type": "text", "text": "key"}, unknown,
        {"type": "text", "text": "tail"}]});
    let mut added = typed(&body);
    answer(
        &mut added,
        false,
        json!([{"op": "append", "block": 1, "text": "!"}]),
    );
    let (result, _) = finish(added, &body);
    let mut expected = body.clone();
    expected["content"][3]["text"] = json!("tail!");
    assert_eq!(result, expected);

    let mut replaced = typed(&body);
    let sent = answer(
        &mut replaced,
        false,
        json!([{"op": "replace", "block": 0, "value": "[hidden]"}]),
    );
    assert_eq!(sent.blocks, ["key", "tail"]);
    let (result, _) = finish(replaced, &body);
    assert_eq!(
        result["content"],
        json!([
            {"type": "image", "mimeType": "image/png", "data": "AAAA", "width": 1, "height": 1},
            {"type": "text", "text": "[hidden]"},
            {"type": "text", "text": "tail"},
        ])
    );

    // An older reply's picture may give no size, and gets none here.
    let picture = json!({"type": "image", "mimeType": "image/png", "data": "AAAA"});
    let body = json!({"content": [picture, {"type": "text", "text": "key"}]});
    for op in [
        json!({"op": "append", "block": 0, "text": "!"}),
        json!({"op": "replace", "block": 0, "value": "key!"}),
    ] {
        let mut hooked = reply(&body);
        answer(&mut hooked, false, json!([op]));
        let (result, _) = finish(hooked, &body);
        assert_eq!(
            result["content"],
            json!([picture, {"type": "text", "text": "key!"}])
        );
    }
}

#[test]
fn a_reply_without_text_is_only_for_a_hook_that_reads_its_data() {
    for body in [
        json!({"content": []}),
        json!({"content": [{"type": "image", "mimeType": "image/png", "data": "AAAA"}]}),
        json!({"structuredContent": ["no object"]}),
    ] {
        assert!(HookedReply::of_result(&body, None).is_none(), "{body}");
    }
    for (body, block) in [
        (json!("bare"), "bare"),
        (json!({"output": "old", "content": []}), "old"),
        (json!({"output": ""}), ""),
    ] {
        let sent = reply(&body).request(false).unwrap().unwrap();
        assert_eq!(sent.blocks, [block]);
    }

    let body = json!({"structuredContent": {"key": "secret"}, "content": [], "copy": "secret"});
    let mut data = reply(&body);
    assert!(!data.has_text());
    assert_eq!(data.request(false), Ok(None));
    let sent = answer(
        &mut data,
        true,
        json!([{"op": "replace_structured", "value": {"key": "[hidden]"}}]),
    );
    assert_eq!(json!(sent.structured), json!({"key": "secret"}));
    assert!(sent.blocks.is_empty());
    assert_eq!(
        finish(data, &body).0,
        json!({"structuredContent": {"key": "[hidden]"}, "content": []})
    );
}

/// After a `replace` only the content, the failure and the call's state stay. Without one
/// every member does.
#[test]
fn only_a_replaced_result_loses_its_other_members() {
    let body = json!({"content": [{"type": "text", "text": "key"}],
        "structuredContent": {"secret": "key"}, "title": "key", "error": {"message": "key"},
        "errorCode": "denied", "output_refs": ["key"], "output": "key",
        "held": {"reason": "running", "yielded": true, "detail": {"last_line": "key"}}});
    let mut replaced = reply(&body);
    answer(
        &mut replaced,
        false,
        json!([{"op": "replace", "block": 0, "value": "x"}]),
    );
    let content = json!([{"type": "text", "text": "x"}]);
    assert_eq!(
        finish(replaced, &body).0,
        json!({"content": content, "isError": true, "errorCode": "denied",
            "held": {"reason": "running", "yielded": true}})
    );
    let mut added = reply(&body);
    answer(
        &mut added,
        false,
        json!([{"op": "append", "block": 0, "text": "x"}]),
    );
    let mut expected = body.clone();
    expected["content"] = json!([{"type": "text", "text": "keyx"}]);
    expected.as_object_mut().unwrap().remove("output");
    assert_eq!(finish(added, &body).0, expected);
    // The same text again is no change.
    let mut same = reply(&body);
    answer(
        &mut same,
        false,
        json!([{"op": "replace", "block": 0, "value": "key"}]),
    );
    assert!(!same.changed());
}

/// The data stays when the hook that replaced text was given it, and goes when it wasn't. A
/// hook that takes the data out takes an older provider's own copy of it, too.
#[test]
fn data_stays_only_as_a_hook_that_read_it_left_it() {
    let body = json!({"content": [{"type": "text", "text": "key"}], "copy": {"secret": "key"},
        "structuredContent": {"secret": "key"}, "held": {"reason": "r", "detail": 1}});
    let text = json!({"op": "replace", "block": 0, "value": "x"});
    let data = json!({"op": "replace_structured", "value": {"secret": "x"}});
    let none = json!({"op": "replace_structured"});
    let held = json!({"reason": "r"});
    let content = json!([{"type": "text", "text": "x"}]);
    for (reads, ops, expected) in [
        (
            false,
            json!([text]),
            json!({"content": content, "held": held}),
        ),
        (
            true,
            json!([text]),
            json!({"content": content, "held": held, "structuredContent": {"secret": "key"}}),
        ),
        (
            true,
            json!([text, data]),
            json!({"content": content, "held": held, "structuredContent": {"secret": "x"}}),
        ),
        (
            true,
            json!([data]),
            json!({"content": body["content"], "held": body["held"],
                "structuredContent": {"secret": "x"}}),
        ),
        (
            true,
            json!([none]),
            json!({"content": body["content"], "held": body["held"]}),
        ),
    ] {
        let mut hooked = reply(&body);
        let sent = answer(&mut hooked, reads, ops.clone());
        assert_eq!(sent.structured.is_some(), reads);
        assert!(hooked.changed());
        assert_eq!(finish(hooked, &body).0, expected, "{ops}");
    }
    // A hook that wasn't given the data can't replace it.
    let mut hooked = reply(&body);
    hooked.request(false).unwrap();
    let ops: Vec<Operation> = serde_json::from_value(json!([none])).unwrap();
    assert_eq!(hooked.apply(&ops), Err(AnswerProblem::StructuredNotSent));
    assert!(!hooked.changed());
}

/// Data that has no room beside the text is in neither the request nor the result.
#[test]
fn data_too_large_for_a_hook_that_reads_it_is_left_out_of_the_result() {
    let body = json!({"content": [{"type": "text", "text": "short"}],
        "structuredContent": {"all": "x".repeat(HOOK_BLOCKS_MAX_BYTES)}});
    let mut hooked = reply(&body);
    let sent = answer(&mut hooked, true, json!([]));
    assert_eq!((sent.structured, sent.structured_omitted), (None, true));
    assert_eq!(finish(hooked, &body).0, parts(&["short"]));
}

/// A refusal's additions stay whole, and the host's limit holds for the whole refusal as the
/// host gets it, escapes and all.
#[test]
fn a_refusal_makes_room_for_what_was_added() {
    let message = "a \"quoted\" line\n".repeat(4_000);
    let hooked = |op: Value| {
        let mut text = HookedReply::of_message(message.clone());
        answer(&mut text, false, json!([op]));
        text
    };
    let added = || hooked(json!({"op": "append", "block": 0, "text": "[checked]"}));
    let detail = json!({"path": "/tmp"});
    let refused = |outcome: Outcome| match outcome {
        Outcome::ProviderError {
            code,
            message,
            detail,
        } => (code, message, detail),
        other => panic!("{other:?}"),
    };
    let (outcome, cut) = added().finish_refusal("no", detail.clone(), None, "k");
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
    let limit = || Some((host, host.limit.clone()));
    let (outcome, cut) = added().finish_refusal("no", detail.clone(), limit(), "k");
    let units = host.limit.unit.measure(&(host.refusal_text)(&outcome));
    assert!(units <= host.limit.max, "{units}");
    assert!(units + 40 > host.limit.max, "{units}");
    let (_, shown, kept_detail) = refused(outcome);
    assert!(shown.contains("[checked]\n[The runner cut"), "{shown}");
    assert_eq!(kept_detail, detail);
    assert!(cut.unwrap().bytes_omitted > 40_000);

    // A detail without room gives way to the message, and one beside a replaced message goes.
    let large = json!({"path": "p".repeat(host.limit.max)});
    let (outcome, _) = added().finish_refusal("no", large, limit(), "k");
    let units = host.limit.unit.measure(&(host.refusal_text)(&outcome));
    assert!(units <= host.limit.max, "{units}");
    let (_, shown, kept_detail) = refused(outcome);
    assert!(shown.starts_with("a \"quoted\" line\n"), "{shown}");
    assert_eq!(kept_detail, Value::Null);
    let replaced = hooked(json!({"op": "replace", "block": 0, "value": "clean"}));
    let (outcome, cut) = replaced.finish_refusal("no", detail, limit(), "k");
    assert_eq!(
        (refused(outcome), cut),
        (("no".into(), "clean".into(), Value::Null), None)
    );
}
