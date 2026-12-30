use super::*;
use serde_json::{json, Value};

/// A render plan from its JSON parts, as the module serves it.
fn plan(items: Value, drop: Value, through: Option<&str>, last_tag: u64) -> HostPlan {
    HostPlan {
        items: serde_json::from_value(items).unwrap(),
        drop: serde_json::from_value(drop).unwrap(),
        through: through.map(str::to_owned),
        last_tag,
        signs_above: None,
    }
}

fn known(mid: &str, ordinal: u64, parts: &[Option<&str>]) -> KnownMessage {
    KnownMessage {
        mid: mid.to_owned(),
        ordinal,
        parts: parts.iter().map(|part| part.map(str::to_owned)).collect(),
    }
}

fn walked(raw: &[&str]) -> Vec<Message> {
    raw.iter()
        .map(|message| Message::parse(message.as_bytes().to_vec()).unwrap())
        .collect()
}

/// The rendered messages, each as its bytes.
fn rendered(raw: &[&str], known: &[KnownMessage], plan: &HostPlan) -> Result<Vec<String>, String> {
    render_anthropic(&walked(raw), known, plan, 1)
        .map_err(String::from)
        .map(|out| {
            out.into_iter()
                .map(|message| {
                    let text = String::from_utf8(message.bytes).unwrap();
                    serde_json::from_str::<Value>(&text).expect("each message is JSON");
                    text
                })
                .collect()
        })
}

/// The plan's inserted head and the entries it keeps go out in plan order; an entry it
/// doesn't name before the newest it covers is left out, and one newer goes as it is. A
/// kept part's number goes in front of its text (an answer's cleaned of the number the
/// model echoed), a dropped part is left out, and every other byte is Claude Code's with
/// its cache marker off. A user message left with one plain text is written as that text.
#[test]
fn a_plan_renders_its_head_and_kept_entries_in_order_with_their_numbers() {
    let raw = [
        r#"{"role":"user","content":"old question"}"#,
        r#"{"role":"assistant","content":[{"type":"text","text":"old answer"}]}"#,
        r#"{"role":"user","content":[{"type":"text","text":"keep"},{"type":"text","text":"drop me"}]}"#,
        r#"{"role":"assistant","content":[{"type":"thinking","thinking":"plan","signature":"sig"},{"type":"text","text":"§7§ an answer"}]}"#,
        r#"{"role":"user","content":[{"type":"text","text":"next","cache_control":{"type":"ephemeral"}}]}"#,
    ];
    let known = [
        known("u0", 1, &[Some("0")]),
        known("a0", 2, &[Some("0")]),
        known("u1", 3, &[Some("0"), Some("1")]),
        known("a1", 4, &[Some("0"), Some("1")]),
        known("u2", 5, &[Some("0")]),
    ];
    let plan = plan(
        json!([
            {"item": "insert", "id": "head", "role": "user", "texts": ["what came before"]},
            {"item": "entry", "mid": "u1", "ordinal": 3, "parts": [{"id": "0", "tag": 3, "prefix": true}]},
            {"item": "entry", "mid": "a1", "ordinal": 4,
             "parts": [{"id": "0", "prefix": false}, {"id": "1", "tag": 5, "prefix": true}]}
        ]),
        json!({"u1": ["1"]}),
        Some("a1"),
        5,
    );
    assert_eq!(
        rendered(&raw, &known, &plan).unwrap(),
        [
            r#"{"role":"user","content":"what came before"}"#,
            r#"{"role":"user","content":"§3§ keep"}"#,
            r#"{"role":"assistant","content":[{"type":"thinking","thinking":"plan","signature":"sig"},{"type":"text","text":"§5§ an answer"}]}"#,
            r#"{"role":"user","content":"next"}"#,
        ]
    );
}

/// The messages of a tool turn: a prompt, an answer making two calls, their results, the
/// answer after them, and the next prompt.
const TOOL_TURN: [&str; 5] = [
    r#"{"role":"user","content":"go"}"#,
    r#"{"role":"assistant","content":[{"type":"text","text":"calling"},{"type":"tool_use","id":"t1","name":"echo","input":{"text":"a"}},{"type":"tool_use","id":"t2","name":"read","input":{"path":"x"}}]}"#,
    r#"{"role":"user","content":[{"tool_use_id":"t1","type":"tool_result","content":[{"type":"text","text":"one"}]},{"tool_use_id":"t2","type":"tool_result","content":"two"}]}"#,
    r#"{"role":"assistant","content":[{"type":"text","text":"done"}]}"#,
    r#"{"role":"user","content":"next"}"#,
];

fn tool_turn_known() -> [KnownMessage; 5] {
    [
        known("u0", 1, &[Some("0")]),
        known("a0", 2, &[Some("0"), Some("t1"), Some("t2")]),
        known("r0", 3, &[None, None]),
        known("a1", 4, &[Some("0")]),
        known("u1", 5, &[Some("0")]),
    ]
}

fn tool_turn_plan(drop: Value) -> HostPlan {
    plan(
        json!([
            {"item": "entry", "mid": "u0", "ordinal": 1, "parts": []},
            {"item": "entry", "mid": "a0", "ordinal": 2, "parts": [
                {"id": "0", "tag": 2, "prefix": true},
                {"id": "t1", "tag": 3, "prefix": true},
                {"id": "t2", "tag": 4, "prefix": true}]},
            {"item": "entry", "mid": "a1", "ordinal": 4, "parts": []},
            {"item": "entry", "mid": "u1", "ordinal": 5, "parts": []}
        ]),
        drop,
        Some("u1"),
        5,
    )
}

/// A tool part is the call with its result in the next message: a dropped one leaves both
/// out, a kept one's number goes on its result. The message holding the results goes right
/// after its answer though the plan names no part of it.
#[test]
fn a_tool_part_is_its_call_and_its_result_kept_or_dropped_together() {
    let out = rendered(
        &TOOL_TURN,
        &tool_turn_known(),
        &tool_turn_plan(json!({"a0": ["t2"]})),
    )
    .unwrap();
    assert_eq!(
        out,
        [
            TOOL_TURN[0],
            r#"{"role":"assistant","content":[{"type":"text","text":"§2§ calling"},{"type":"tool_use","id":"t1","name":"echo","input":{"text":"a"}}]}"#,
            r#"{"role":"user","content":[{"tool_use_id":"t1","type":"tool_result","content":[{"type":"text","text":"§3§ one"}]}]}"#,
            TOOL_TURN[3],
            TOOL_TURN[4],
        ]
    );
}

/// The rendered messages as a request the gateway's last check passes.
fn sendable(out: &[String]) {
    let body = format!(r#"{{"messages":[{}]}}"#, out.join(","));
    super::super::outbound::check(body.as_bytes()).unwrap();
}

/// A message left with no blocks is not sent. When that puts two answers next to each
/// other, because every call of one was dropped and its text kept, both go out as they are.
#[test]
fn a_message_left_empty_is_not_sent_and_the_answers_around_it_both_go_out() {
    let out = rendered(
        &TOOL_TURN,
        &tool_turn_known(),
        &tool_turn_plan(json!({"a0": ["0", "t1", "t2"]})),
    )
    .unwrap();
    assert_eq!(out, [TOOL_TURN[0], TOOL_TURN[3], TOOL_TURN[4]]);
    let out = rendered(
        &TOOL_TURN,
        &tool_turn_known(),
        &tool_turn_plan(json!({"a0": ["t1", "t2"]})),
    )
    .unwrap();
    assert_eq!(
        out,
        [
            TOOL_TURN[0],
            r#"{"role":"assistant","content":[{"type":"text","text":"§2§ calling"}]}"#,
            TOOL_TURN[3],
            TOOL_TURN[4],
        ]
    );
    sendable(&out);
}

/// Answers next to each other are one turn to the provider, which may hold the reasoning of
/// one of them only: with more, all of it is left out. An answer that was nothing but
/// reasoning is then not sent, and an answer standing alone keeps its own.
#[test]
fn answers_next_to_each_other_keep_the_reasoning_of_at_most_one() {
    let thinking = |of: &str| format!(r#"{{"type":"thinking","thinking":"","signature":"{of}"}},"#);
    let turn = |first: &str, second: &str| {
        [
            TOOL_TURN[0].to_owned(),
            TOOL_TURN[1].replacen(
                r#"{"type":"text""#,
                &format!(r#"{first}{{"type":"text""#),
                1,
            ),
            TOOL_TURN[2].to_owned(),
            TOOL_TURN[3].replacen(
                r#"{"type":"text""#,
                &format!(r#"{second}{{"type":"text""#),
                1,
            ),
            TOOL_TURN[4].to_owned(),
        ]
    };
    let render = |raw: &[String; 5], drop: Value| {
        let mut known = tool_turn_known();
        for at in [1, 3] {
            if raw[at].contains("thinking") {
                known[at].parts.insert(0, None);
            }
        }
        let raw: Vec<&str> = raw.iter().map(String::as_str).collect();
        let out = rendered(&raw, &known, &tool_turn_plan(drop)).unwrap();
        sendable(&out);
        out
    };
    let calls = || json!({"a0": ["t1", "t2"]});

    let both = turn(&thinking("s0"), &thinking("s1"));
    let out = render(&both, calls());
    assert_eq!(
        out[1..3],
        [
            r#"{"role":"assistant","content":[{"type":"text","text":"§2§ calling"}]}"#,
            TOOL_TURN[3],
        ]
    );
    let out = render(&both, json!({"a0": ["0", "t1", "t2"]}));
    assert_eq!(out, [TOOL_TURN[0], TOOL_TURN[3], TOOL_TURN[4]]);

    let out = render(&turn("", &thinking("s1")), calls());
    assert_eq!(out[2], turn("", &thinking("s1"))[3]);

    let out = render(&both, json!({"a0": ["t2"]}));
    assert!(out[1].contains(r#""signature":"s0""#), "{}", out[1]);
    assert_eq!(out[3], both[3]);
}

/// Several calls dropped in one view: a run of three answers, one of them keeping a call of
/// its own, and a second run further on.
#[test]
fn every_run_of_answers_in_a_request_goes_out() {
    let call =
        |id: &str| format!(r#"{{"type":"tool_use","id":"{id}","name":"echo","input":{{}}}}"#);
    let result = |id: &str| {
        format!(r#"{{"tool_use_id":"{id}","type":"tool_result","content":"{id} result"}}"#)
    };
    let mut raw = vec![r#"{"role":"user","content":"go"}"#.to_owned()];
    let mut held = vec![known("u0", 1, &[Some("0")])];
    for at in 0..5 {
        let (first, second) = (format!("t{at}a"), format!("t{at}b"));
        raw.push(format!(
            r#"{{"role":"assistant","content":[{{"type":"text","text":"step {at}"}},{},{}]}}"#,
            call(&first),
            call(&second)
        ));
        raw.push(format!(
            r#"{{"role":"user","content":[{},{}]}}"#,
            result(&first),
            result(&second)
        ));
        let ordinal = 2 + 2 * at;
        held.push(known(
            &format!("a{at}"),
            ordinal,
            &[Some("0"), Some(first.as_str()), Some(second.as_str())],
        ));
        held.push(known(&format!("r{at}"), ordinal + 1, &[None, None]));
    }
    let items: Vec<Value> = std::iter::once(("u0".to_owned(), 1))
        .chain((0..5).map(|at| (format!("a{at}"), 2 + 2 * at)))
        .map(|(mid, ordinal)| json!({"item":"entry","mid":mid,"ordinal":ordinal,"parts":[]}))
        .collect();
    let plan = plan(
        json!(items),
        json!({"a0": ["t0a", "t0b"], "a1": ["t1a", "t1b"], "a2": ["t2a"], "a3": ["t3a", "t3b"]}),
        Some("a4"),
        20,
    );
    let raw: Vec<&str> = raw.iter().map(String::as_str).collect();
    let out = rendered(&raw, &held, &plan).unwrap();
    sendable(&out);
    let roles: Vec<bool> = out.iter().map(|m| m.contains(r#""assistant""#)).collect();
    assert_eq!(roles, [false, true, true, true, false, true, true, false]);
    assert!(out[3].contains("step 2") && out[3].contains("t2b") && !out[3].contains("t2a"));
    assert!(out[4].contains("t2b result") && !out[4].contains("t2a result"));
}

/// The fields a view replaces change only their own bytes: a text part's text, one member
/// of a call's input (added last when the input lacks it), a result's content and the
/// attachments it keeps. A result's number goes in front of its first text, or in a text of
/// its own holding the part's label when it has none, and the sends that rode it follow
/// its text as the gateway already appends them.
#[test]
fn replacements_numbers_and_rides_change_only_their_own_bytes() {
    let raw = [
        r#"{"role":"user","content":"go"}"#,
        r#"{"role":"assistant","content":[{"type":"text","text":"long reasoning"},{"type":"tool_use","id":"t1","name":"echo","input":{"text":"a","n":1}},{"type":"tool_use","id":"t2","name":"shot","input":{}},{"type":"tool_use","id":"t3","name":"read","input":{"path":"x"}},{"type":"tool_use","id":"t4","name":"ping","input":{}}]}"#,
        r#"{"role":"user","content":[{"tool_use_id":"t1","type":"tool_result","content":[{"type":"text","text":"a long output"}],"is_error":false},{"tool_use_id":"t2","type":"tool_result","content":[{"type":"image","source":{"type":"base64","media_type":"image/png","data":"AA"}},{"type":"image","source":{"type":"base64","media_type":"image/png","data":"BB"}}]},{"tool_use_id":"t3","type":"tool_result","content":"text"},{"tool_use_id":"t4","type":"tool_result"}]}"#,
    ];
    let known = [
        known("u0", 1, &[Some("0")]),
        known(
            "a0",
            2,
            &[Some("0"), Some("t1"), Some("t2"), Some("t3"), Some("t4")],
        ),
        known("r0", 3, &[None, None, None, None]),
    ];
    let plan = plan(
        json!([
            {"item": "entry", "mid": "u0", "ordinal": 1, "parts": []},
            {"item": "entry", "mid": "a0", "ordinal": 2, "parts": [
                {"id": "0", "tag": 2, "prefix": true, "replace": [{"field": "text", "value": "short"}]},
                {"id": "t1", "tag": 3, "prefix": false,
                 "replace": [{"field": "output", "value": "[dropped §3§]"},
                             {"field": "input.text", "value": "[cut]"},
                             {"field": "input.extra", "value": {"k": [1]}}],
                 "rides": [{"index": 0, "sender": "notifier", "text": "a note", "text_bytes": 6}]},
                {"id": "t2", "tag": 4, "prefix": true, "empty_result_label": "[image]",
                 "replace": [{"field": "attachments", "value": ["1"]}]},
                {"id": "t3", "tag": 5, "prefix": true,
                 "rides": [{"index": 0, "sender": "notifier", "text": "first", "text_bytes": 5},
                           {"index": 1, "sender": "notifier", "text": "second", "text_bytes": 6}]},
                {"id": "t4", "tag": 6, "prefix": true}]}
        ]),
        json!({}),
        Some("r0"),
        6,
    );
    let out = rendered(&raw, &known, &plan).unwrap();
    assert_eq!(
        out[1],
        r#"{"role":"assistant","content":[{"type":"text","text":"§2§ short"},{"type":"tool_use","id":"t1","name":"echo","input":{"text":"[cut]","n":1,"extra":{"k":[1]}}},{"type":"tool_use","id":"t2","name":"shot","input":{}},{"type":"tool_use","id":"t3","name":"read","input":{"path":"x"}},{"type":"tool_use","id":"t4","name":"ping","input":{}}]}"#
    );
    assert_eq!(
        out[2],
        concat!(
            r#"{"role":"user","content":["#,
            r#"{"tool_use_id":"t1","type":"tool_result","content":"[dropped §3§]\n\na note","is_error":false},"#,
            r#"{"tool_use_id":"t2","type":"tool_result","content":[{"type":"text","text":"§4§ [image]"},{"type":"image","source":{"type":"base64","media_type":"image/png","data":"BB"}}]},"#,
            r#"{"tool_use_id":"t3","type":"tool_result","content":"§5§ text\n\nfirst\n\nsecond"},"#,
            r#"{"tool_use_id":"t4","type":"tool_result","content":[{"type":"text","text":"§6§ "}]}"#,
            r#"]}"#
        )
    );
}

/// A plan that can't be rendered over the request refuses the step: one keeping an entry
/// the request doesn't carry, covering one it doesn't know, replacing a field no renderer
/// knows, or given parts that don't match the message's blocks; and a request whose result
/// doesn't follow the answer making its call.
#[test]
fn a_plan_the_request_doesnt_match_refuses_the_step() {
    let turn = tool_turn_known();
    let mut keeps_gone = tool_turn_plan(json!({}));
    keeps_gone.items.push(
        serde_json::from_value(json!({"item": "entry", "mid": "gone", "ordinal": 9, "parts": []}))
            .unwrap(),
    );
    let mut covers_gone = tool_turn_plan(json!({}));
    covers_gone.through = Some("gone".to_owned());
    let odd_field = plan(
        json!([{"item": "entry", "mid": "u0", "ordinal": 1,
                "parts": [{"id": "0", "prefix": false, "replace": [{"field": "colour", "value": "red"}]}]}]),
        json!({}),
        None,
        1,
    );
    let mut miscounted = turn.clone();
    miscounted[1].parts.pop();
    for (known, plan, why) in [
        (&turn[..], &keeps_gone, "keeps entry gone"),
        (&turn[..], &covers_gone, "covers entry gone"),
        (&turn[..], &odd_field, "part field colour"),
        (
            &miscounted[..],
            &tool_turn_plan(json!({})),
            "names 2 parts for a message of 3 blocks",
        ),
    ] {
        let refused = rendered(&TOOL_TURN, known, plan).unwrap_err();
        assert!(refused.contains(why), "{refused} lacks {why}");
    }
    let detached = [
        TOOL_TURN[0],
        TOOL_TURN[2],
        TOOL_TURN[1],
        TOOL_TURN[3],
        TOOL_TURN[4],
    ];
    let detached_known = [
        known("u0", 1, &[Some("0")]),
        known("r0", 2, &[None, None]),
        known("a0", 3, &[Some("0"), Some("t1"), Some("t2")]),
        known("a1", 4, &[Some("0")]),
        known("u1", 5, &[Some("0")]),
    ];
    let whole = plan(
        json!([{"item": "entry", "mid": "r0", "ordinal": 2, "parts": []}]),
        json!({}),
        Some("r0"),
        5,
    );
    let refused = rendered(&detached, &detached_known, &whole).unwrap_err();
    assert!(refused.contains("doesn't follow the answer"), "{refused}");
}

/// With no newest entry covered, every message the plan doesn't name goes as it is, after
/// what it names.
#[test]
fn a_plan_covering_nothing_sends_every_message_it_doesnt_name_as_it_is() {
    let plan = plan(
        json!([{"item": "insert", "id": "head", "role": "user", "texts": ["a", "b"]}]),
        json!({}),
        None,
        0,
    );
    let out = rendered(&TOOL_TURN, &tool_turn_known(), &plan).unwrap();
    assert_eq!(
        out[0],
        r#"{"role":"user","content":[{"type":"text","text":"a"},{"type":"text","text":"b"}]}"#
    );
    assert_eq!(out[1..], TOOL_TURN);
}

fn outs(raw: &[&str], mids: &[Option<&str>]) -> Vec<Out> {
    raw.iter()
        .zip(mids)
        .enumerate()
        .map(|(at, (bytes, mid))| Out {
            bytes: bytes.as_bytes().to_vec(),
            role: Message::parse(bytes.as_bytes().to_vec()).unwrap().role,
            mid: mid.map(str::to_owned),
            source: mid.map(|_| at),
            media: Default::default(),
        })
        .collect()
}

fn texts(out: &[Out]) -> Vec<String> {
    out.iter()
        .map(|message| String::from_utf8(message.bytes.clone()).unwrap())
        .collect()
}

/// Plan notes and turn notes are placed as the gateway places them on any request: a plan
/// note right after the user message it names, joining Claude Code's control message
/// standing there or in a system message of its own; a turn note after its call's result
/// where a system message can stand, else appended to the result. Notes whose message the
/// request doesn't carry are reported; the sends that rode a result without being a note
/// come from the plan instead and are not placed here.
#[test]
fn notes_are_placed_as_the_gateway_places_them_on_any_request() {
    let raw = [
        r#"{"role":"user","content":"go"}"#,
        r#"{"role":"system","content":[],"output_config":{"effort":"medium"}}"#,
        r#"{"role":"assistant","content":[{"type":"tool_use","id":"t1","name":"echo","input":{}}]}"#,
        r#"{"role":"user","content":[{"tool_use_id":"t1","type":"tool_result","content":"one"}]}"#,
        r#"{"role":"assistant","content":[{"type":"tool_use","id":"t2","name":"echo","input":{}}]}"#,
        r#"{"role":"user","content":[{"tool_use_id":"t2","type":"tool_result","content":"two"},{"type":"text","text":"steer"}]}"#,
        r#"{"role":"user","content":"later"}"#,
    ];
    let mut out = outs(
        &raw,
        &[
            Some("u0"),
            Some("s0"),
            Some("msg_a"),
            Some("r1"),
            Some("msg_b"),
            Some("r2"),
            Some("u1"),
        ],
    );
    let notes = [
        Note {
            after: "u0".into(),
            request_after: None,
            texts: vec!["plan changed".into()],
        },
        Note {
            after: "u1".into(),
            request_after: None,
            texts: vec!["also".into()],
        },
        Note {
            after: "gone".into(),
            request_after: None,
            texts: vec!["lost".into()],
        },
    ];
    let send = |mid: &str, tool_use: &str, text: &str, note: bool| ResultSend {
        mid: mid.into(),
        tool_use: tool_use.into(),
        text: text.into(),
        note,
    };
    let sends = [
        send("msg_a", "t1", "after one", true),
        send("msg_b", "t2", "after two", true),
        send("msg_a", "t1", "rides from the plan", false),
        send("msg_x", "t9", "nowhere", true),
    ];
    let (missing, unplaced) = place_notes(&mut out, &notes, &sends).unwrap();
    assert_eq!(missing, ["gone"]);
    assert_eq!(unplaced, ["msg_x/t9"]);
    assert_eq!(
        texts(&out),
        [
            raw[0],
            r#"{"role":"system","content":[{"type":"text","text":"plan changed"}],"output_config":{"effort":"medium"}}"#,
            raw[2],
            raw[3],
            r#"{"role":"system","content":[{"type":"text","text":"after one"}]}"#,
            raw[4],
            r#"{"role":"user","content":[{"tool_use_id":"t2","type":"tool_result","content":"two\n\nafter two"},{"type":"text","text":"steer"}]}"#,
            raw[6],
            r#"{"role":"system","content":[{"type":"text","text":"also"}]}"#,
        ]
    );
}

/// A view can keep two prompts and leave out the answer between them. A plan note on the
/// first then can't be a system message of its own, which the provider refuses before a
/// user message: its texts end that prompt's content, and the request passes the outbound
/// check.
#[test]
fn a_plan_note_before_another_prompt_ends_its_own_message() {
    let raw = [
        r#"{"role":"user","content":"first"}"#,
        r#"{"role":"user","content":[{"type":"text","text":"second"}]}"#,
        r#"{"role":"assistant","content":[{"type":"text","text":"done"}]}"#,
    ];
    let mut out = outs(&raw, &[Some("u0"), Some("u1"), Some("msg_a")]);
    let notes = [Note {
        after: "u0".into(),
        request_after: None,
        texts: vec!["plan changed".into()],
    }];
    let (missing, unplaced) = place_notes(&mut out, &notes, &[]).unwrap();
    assert!(missing.is_empty() && unplaced.is_empty());
    assert_eq!(
        texts(&out),
        [
            r#"{"role":"user","content":[{"type":"text","text":"first"},{"type":"text","text":"plan changed"}]}"#,
            raw[1],
            raw[2],
        ]
    );
    let body = format!(r#"{{"messages":[{}]}}"#, texts(&out).join(","));
    super::super::outbound::check(body.as_bytes()).unwrap();
}

/// Every cache marker on the rendered messages is the gateway's: one on the last block of
/// the settled part (before the newest run's prompt), one on the newest message's last
/// block, each skipping what the provider takes no marker on (reasoning, an empty text,
/// a message with no blocks), and a text written as a string becoming a block to hold it.
/// One block takes one marker.
#[test]
fn the_gateway_marks_the_end_of_the_settled_part_and_the_newest_message() {
    let marker = br#"{"type":"ephemeral","ttl":"1h"}"#;
    let raw = [
        r#"{"role":"user","content":"head"}"#,
        r#"{"role":"assistant","content":[{"type":"text","text":"answer"},{"type":"thinking","thinking":"t","signature":"s"}]}"#,
        r#"{"role":"user","content":"prompt"}"#,
        r#"{"role":"assistant","content":[{"type":"tool_use","id":"t1","name":"echo","input":{}},{"type":"text","text":""}]}"#,
        r#"{"role":"user","content":[{"tool_use_id":"t1","type":"tool_result","content":"ok"}]}"#,
        r#"{"role":"system","content":[],"output_config":{"effort":"medium"}}"#,
    ];
    let mut out = outs(
        &raw,
        &[
            None,
            Some("a0"),
            Some("u1"),
            Some("a1"),
            Some("r1"),
            Some("s"),
        ],
    );
    // The head is the plan's own message, so it has no place in the request.
    cache_markers(&mut out, 2, marker).unwrap();
    assert_eq!(
        texts(&out),
        [
            raw[0],
            r#"{"role":"assistant","content":[{"type":"text","text":"answer","cache_control":{"type":"ephemeral","ttl":"1h"}},{"type":"thinking","thinking":"t","signature":"s"}]}"#,
            raw[2],
            raw[3],
            r#"{"role":"user","content":[{"tool_use_id":"t1","type":"tool_result","content":"ok","cache_control":{"type":"ephemeral","ttl":"1h"}}]}"#,
            raw[5],
        ]
    );
    // A run whose prompt is the only message: the head ends the settled part, and the
    // prompt, written as a string, becomes a block to hold the newest marker.
    let mut out = outs(&[raw[0], raw[2]], &[None, Some("u1")]);
    cache_markers(&mut out, 1, marker).unwrap();
    assert_eq!(
        texts(&out),
        [
            r#"{"role":"user","content":[{"type":"text","text":"head","cache_control":{"type":"ephemeral","ttl":"1h"}}]}"#,
            r#"{"role":"user","content":[{"type":"text","text":"prompt","cache_control":{"type":"ephemeral","ttl":"1h"}}]}"#,
        ]
    );
    // The settled part ending on the newest block marks it once.
    let mut out = outs(&[raw[0]], &[None]);
    cache_markers(&mut out, 5, marker).unwrap();
    assert_eq!(
        texts(&out),
        [
            r#"{"role":"user","content":[{"type":"text","text":"head","cache_control":{"type":"ephemeral","ttl":"1h"}}]}"#
        ]
    );
}

/// The newest run starts at the request's last user message holding no tool result.
#[test]
fn the_newest_run_starts_at_the_last_prompt() {
    assert_eq!(run_start(&walked(&TOOL_TURN)), 4);
    assert_eq!(run_start(&walked(&TOOL_TURN[..3])), 0);
    assert_eq!(run_start(&walked(&[TOOL_TURN[1], TOOL_TURN[2]])), 0);
}

fn result_edit_vectors() -> Vec<Value> {
    use sha2::{Digest, Sha256};
    let root =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("test-vectors/result-edits-v1");
    let sums = std::fs::read_to_string(root.join("SHA256SUMS")).unwrap();
    let mut vectors: Vec<Value> = sums
        .lines()
        .map(|line| {
            let (digest, file) = line.split_once("  ").unwrap();
            let bytes = std::fs::read(root.join(file)).unwrap();
            assert_eq!(format!("{:x}", Sha256::digest(&bytes)), digest, "{file}");
            serde_json::from_slice(&bytes).unwrap()
        })
        .collect();
    assert_eq!(vectors.len(), 48);
    vectors.sort_by_key(|vector| vector["name"] != "text-image-output");
    vectors
}

fn result_edit_case(vector: &Value, epoch: u32) -> Result<Value, String> {
    let stored = &vector["stored"];
    let content = if let Some(blocks) = stored["content"].as_array() {
        Value::Array(blocks.iter().map(|block| {
            if block["type"] == "text" { block.clone() }
            else { json!({"type": "image", "source": {"type": "base64", "media_type": block["media_type"], "data": block["data"]}}) }
        }).collect())
    } else {
        stored["content"].clone()
    };
    let block = json!({"type": "tool_result", "tool_use_id": "call", "content": content, "is_error": stored["status"] == "error"});
    let part: PlanPart =
        serde_json::from_value(json!({"id": "call", "prefix": false, "replace": vector["edits"]}))
            .unwrap();
    let bytes = rendered_result(serde_json::to_vec(&block).unwrap(), &part, epoch)?;
    let rendered: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(rendered["is_error"], block["is_error"]);
    Ok(rendered)
}

fn neutral_result_content(rendered: &Value) -> Value {
    match &rendered["content"] {
        Value::String(text) => json!([{"type": "text", "text": text}]),
        Value::Array(blocks) => Value::Array(blocks.iter().map(|block| {
            if block["type"] == "text" { block.clone() }
            else { json!({"type": "image", "media_type": block["source"]["media_type"], "data": block["source"]["data"]}) }
        }).collect()),
        other => panic!("unexpected result content: {other}"),
    }
}

#[test]
fn rendered_result_shared_result_edit_vectors() {
    for vector in result_edit_vectors() {
        let rendered = result_edit_case(&vector, crate::neutral::views::RENDER_EPOCH);
        if vector["rendered"]["refused"].is_string() {
            assert!(
                rendered.is_err(),
                "{}: expected an unknown attachment refusal, got {rendered:?}",
                vector["name"]
            );
        } else {
            assert_eq!(
                neutral_result_content(&rendered.unwrap()),
                vector["rendered"]["content"],
                "{}",
                vector["name"]
            );
        }
    }
}

#[test]
fn rendered_result_render_epoch_preserves_old_view_bytes() {
    let vector = result_edit_vectors()
        .into_iter()
        .find(|vector| vector["name"] == "text-image-output")
        .unwrap();
    let old =
        br#"{"type":"tool_result","tool_use_id":"call","content":"summary","is_error":false}"#;
    let part: PlanPart =
        serde_json::from_value(json!({"id":"call","prefix":false,"replace":vector["edits"]}))
            .unwrap();
    let stored = br#"{"type":"tool_result","tool_use_id":"call","content":[{"type":"text","text":"first"},{"type":"image","source":{"type":"base64","media_type":"image/png","data":"aW1hZ2UtMQ=="}}],"is_error":false}"#;
    for epoch in [1, 2] {
        assert_eq!(
            rendered_result(stored.to_vec(), &part, epoch).unwrap(),
            old,
            "epoch {epoch}"
        );
    }
    assert_eq!(
        neutral_result_content(
            &result_edit_case(&vector, crate::neutral::views::RENDER_EPOCH).unwrap()
        ),
        vector["rendered"]["content"]
    );
}

#[test]
fn render_epoch_newer_uses_the_newest_known_rules() {
    // A rollback or an older host process can encounter a view applied by a newer build.
    let vector = result_edit_vectors()
        .into_iter()
        .find(|vector| vector["name"] == "text-image-output")
        .unwrap();
    let block = json!({"type":"tool_result","tool_use_id":"call","content":[
        {"type":"text","text":"first"},
        {"type":"image","source":{"type":"base64","media_type":"image/png","data":"aW1hZ2UtMQ=="}}
    ]});
    let raw = [json!({"role":"assistant","content":[{"type":"tool_use","id":"call","name":"read","input":{}}]}).to_string(),
        json!({"role":"user","content":[block]}).to_string()];
    let messages = walked(&[&raw[0], &raw[1]]);
    let known = [known("a", 1, &[Some("call")]), known("r", 2, &[None])];
    let plan = plan(
        json!([{"item":"entry","mid":"a","ordinal":1,"parts":[{"id":"call","prefix":false,"replace":vector["edits"]}]}]),
        json!({}),
        Some("r"),
        0,
    );
    let newest = render_anthropic(
        &messages,
        &known,
        &plan,
        crate::neutral::views::RENDER_EPOCH,
    )
    .unwrap();
    assert_ne!(
        newest,
        render_anthropic(&messages, &known, &plan, 2).unwrap()
    );
    assert_eq!(
        render_anthropic(
            &messages,
            &known,
            &plan,
            crate::neutral::views::RENDER_EPOCH + 1
        )
        .unwrap(),
        newest
    );
}

#[test]
fn rendered_result_render_epoch_preserves_plain_text_bytes() {
    let stored = [
        br#"{"type":"tool_result","tool_use_id":"call","content":"first","is_error":false}"#.as_slice(),
        br#"{"type":"tool_result","tool_use_id":"call","content":[{"type":"text","text":"first"},{"type":"text","text":"last"}],"is_error":false}"#,
        br#"{"type":"tool_result","tool_use_id":"call","content":[{"type":"text","text":"first"},{"type":"image","source":{"type":"base64","media_type":"image/png","data":"AA=="}}],"is_error":false}"#,
    ];
    for (at, stored) in stored.iter().enumerate() {
        let output = json!({"field":"output","value":"summary"});
        let none = json!({"field":"attachments","value":[]});
        let edits = if at == 2 {
            vec![json!([output, none]), json!([none, output])]
        } else {
            vec![json!([output])]
        };
        for edits in edits {
            let part: PlanPart =
                serde_json::from_value(json!({"id":"call","prefix":false,"replace":edits}))
                    .unwrap();
            assert_eq!(
                rendered_result(stored.to_vec(), &part, crate::neutral::views::RENDER_EPOCH)
                    .unwrap(),
                rendered_result(stored.to_vec(), &part, 2).unwrap(),
                "stored result {at}: {edits}"
            );
        }
    }
}

/// Each rendered message records where its media sit in the stored message it renders: a
/// view that leaves out a stored image moves the rest in the request but not in the stored
/// message, and a result's kept attachments keep their stored positions.
#[test]
fn rendered_media_keep_their_stored_places() {
    let image = |data: &str| {
        format!(
            r#"{{"type":"image","source":{{"type":"base64","media_type":"image/png","data":"{data}"}}}}"#
        )
    };
    let raw = [
        format!(r#"{{"role":"user","content":[{{"type":"text","text":"look"}},{},{}]}}"#, image("AAAA"), image("BBBB")),
        r#"{"role":"assistant","content":[{"type":"tool_use","id":"t1","name":"shot","input":{}}]}"#.to_owned(),
        format!(r#"{{"role":"user","content":[{{"tool_use_id":"t1","type":"tool_result","content":[{{"type":"text","text":"here"}},{},{}]}}]}}"#, image("CCCC"), image("DDDD")),
    ];
    let raw: Vec<&str> = raw.iter().map(String::as_str).collect();
    let known = [
        known("u0", 1, &[Some("0"), Some("1"), Some("2")]),
        known("a0", 2, &[Some("t1")]),
        known("r0", 3, &[None]),
    ];
    let plan = plan(
        json!([
            {"item": "entry", "mid": "u0", "ordinal": 1, "parts": []},
            {"item": "entry", "mid": "a0", "ordinal": 2, "parts": [
                {"id": "t1", "prefix": false, "replace": [{"field": "attachments", "value": ["2"]}]}]}
        ]),
        json!({"u0": ["1"]}),
        Some("r0"),
        3,
    );
    let out = render_anthropic(
        &walked(&raw),
        &known,
        &plan,
        crate::neutral::views::RENDER_EPOCH_RESULT_EDITS,
    )
    .unwrap();
    let origins: Vec<_> = out.iter().map(|message| message.media.clone()).collect();
    assert_eq!(
        origins[0],
        MediaOrigin {
            own: vec![Some(1)],
            results: Default::default()
        }
    );
    assert_eq!(
        origins[2],
        MediaOrigin {
            own: Vec::new(),
            results: [("t1".to_owned(), vec![Some(2)])].into_iter().collect()
        }
    );
}

/// The stored block, its escapes included, is kept when the model wrote the right number.
#[test]
fn a_reply_with_its_own_number_goes_out_as_the_model_wrote_it() {
    use crate::neutral::views::RENDER_EPOCH;
    let shown = |text: &str, epoch| {
        let block = format!("{{\"type\":\"text\",\"text\":\"{text}\"}}");
        let lowering = Lowering {
            epoch,
            signs_above: None,
        };
        String::from_utf8(prefixed_text(block.as_bytes(), 5, true, lowering).unwrap()).unwrap()
    };
    let block = |text: &str| format!("{{\"type\":\"text\",\"text\":\"{text}\"}}");
    assert_eq!(shown("§5§", RENDER_EPOCH - 1), block("§5§ "));
    assert_eq!(shown("§5§", RENDER_EPOCH), block("§5§"));
    assert_eq!(
        shown("\\u00a75§ a\\n", RENDER_EPOCH),
        block("\\u00a75§ a\\n")
    );
    assert_eq!(shown("a \\u003c b", RENDER_EPOCH), block("§5§ a \\u003c b"));
}
